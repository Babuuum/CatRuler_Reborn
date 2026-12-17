import asyncio
import json
import time
from uuid import UUID

import httpx
import pytest

from app.core.services.generation.credential_routes.fusionbrain import fusionbrain_image
from app.core.services.generation.credential_routes.text import (
    GEMINI_MODEL,
    GEMINI_URL,
    GIGACHAT_CHAT_URL,
    GIGACHAT_MODEL,
    GIGACHAT_OAUTH_URL,
    MAX_RESPONSE,
    CredentialRouteError,
    gemini_text,
    gigachat_text,
)

SCOPE = "GIGACHAT_API_PERS"


def _response(body):
    return httpx.Response(200, stream=httpx.ByteStream(json.dumps(body).encode()))


def _allow(*_):
    return True


def test_gemini_request_and_reassembly():
    def handle(request):
        assert str(request.url) == GEMINI_URL
        assert request.headers["x-goog-api-key"] == "fixture-key"
        assert json.loads(request.content)["contents"][0]["parts"] == [{"text": "cat"}]
        return _response(
            {
                "candidates": [
                    {
                        "finishReason": "STOP",
                        "content": {
                            "parts": [
                                {"text": "skip", "thought": True},
                                {"text": "two "},
                                {"text": "cats"},
                            ]
                        },
                    }
                ]
            }
        )

    def policy(route, model, scope):
        return (route, model, scope) == ("gemini", GEMINI_MODEL, None)

    assert (
        asyncio.run(
            gemini_text(
                "cat",
                "fixture-key",
                policy=policy,
                transport=httpx.MockTransport(handle),
            )
        )
        == "two cats"
    )


@pytest.mark.parametrize("policy", [None, lambda *_: False, lambda *_: 1])
def test_policy_denies_before_any_request(policy):
    def handle(_request):
        pytest.fail("unexpected request")

    transport = httpx.MockTransport(handle)
    with pytest.raises(CredentialRouteError, match="generation_not_authorized"):
        asyncio.run(gemini_text("cat", "fixture", policy=policy, transport=transport))
    with pytest.raises(CredentialRouteError, match="generation_not_authorized"):
        asyncio.run(
            gigachat_text(
                "cat", "fixture", scope=SCOPE, policy=policy, transport=transport
            )
        )


@pytest.mark.parametrize("multiplier", [1, 1000])
def test_gigachat_oauth_exchange(multiplier):
    calls = []

    def handle(request):
        calls.append(str(request.url))
        if str(request.url) == GIGACHAT_OAUTH_URL:
            assert request.headers["Authorization"] == "Basic fixture-key"
            assert UUID(request.headers["RqUID"]).version == 4
            assert request.content == b"scope=GIGACHAT_API_PERS"
            return _response(
                {
                    "access_token": "fixture-token",
                    "expires_at": int(time.time() + 60) * multiplier,
                }
            )
        assert str(request.url) == GIGACHAT_CHAT_URL
        assert request.headers["Authorization"] == "Bearer fixture-token"
        assert json.loads(request.content)["model"] == GIGACHAT_MODEL
        return _response(
            {"choices": [{"finish_reason": "stop", "message": {"content": "cat"}}]}
        )

    assert (
        asyncio.run(
            gigachat_text(
                "cat",
                "fixture-key",
                scope=SCOPE,
                policy=_allow,
                transport=httpx.MockTransport(handle),
            )
        )
        == "cat"
    )
    assert calls == [GIGACHAT_OAUTH_URL, GIGACHAT_CHAT_URL]


@pytest.mark.parametrize("expiry", [0, "bad", False, 10**30])
def test_bad_token_does_not_reach_completion(expiry):
    def handle(request):
        assert str(request.url) == GIGACHAT_OAUTH_URL
        return _response({"access_token": "fixture-token", "expires_at": expiry})

    with pytest.raises(CredentialRouteError, match="invalid_token_expiry"):
        asyncio.run(
            gigachat_text(
                "cat",
                "fixture-key",
                scope=SCOPE,
                policy=_allow,
                transport=httpx.MockTransport(handle),
            )
        )


@pytest.mark.parametrize("provider", ["gemini", "gigachat"])
def test_redirect_is_not_followed(provider):
    expected = GEMINI_URL if provider == "gemini" else GIGACHAT_OAUTH_URL
    calls = []

    def handle(request):
        calls.append(str(request.url))
        return httpx.Response(307, headers={"Location": "https://example.test/fixture"})

    transport = httpx.MockTransport(handle)
    with pytest.raises(CredentialRouteError, match="^upstream_http_error$"):
        if provider == "gemini":
            asyncio.run(
                gemini_text("cat", "fixture-key", policy=_allow, transport=transport)
            )
        else:
            asyncio.run(
                gigachat_text(
                    "cat",
                    "fixture-key",
                    scope=SCOPE,
                    policy=_allow,
                    transport=transport,
                )
            )
    assert calls == [expected]


def test_transport_errors_are_sanitized():
    def handle(request):
        raise httpx.ReadTimeout("fixture-sensitive-details", request=request)

    with pytest.raises(CredentialRouteError, match="^upstream_transport_error$") as exc:
        asyncio.run(
            gemini_text(
                "cat",
                "fixture-key",
                policy=_allow,
                transport=httpx.MockTransport(handle),
            )
        )
    assert exc.value.__context__ is None


def test_response_budget_and_fusionbrain_hold():
    def handle(_request):
        return httpx.Response(200, stream=httpx.ByteStream(b"x" * (MAX_RESPONSE + 1)))

    with pytest.raises(CredentialRouteError, match="response_too_large"):
        asyncio.run(
            gemini_text(
                "cat",
                "fixture-key",
                policy=_allow,
                transport=httpx.MockTransport(handle),
            )
        )
    with pytest.raises(CredentialRouteError, match="fusionbrain_contract_unverified"):
        asyncio.run(fusionbrain_image())
