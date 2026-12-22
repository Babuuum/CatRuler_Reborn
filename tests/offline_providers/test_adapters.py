"""Standalone: run with --confcutdir=tests/offline_providers (no app settings)."""

import base64
import json
from datetime import UTC, datetime, timedelta, timezone

import httpx
import pytest

from app.core.services.generation.provider_foundation.adapters import (
    Credentials,
    Image,
    ProviderError,
    ProviderRegistry,
    base64_image,
    image_bytes,
)
from app.core.services.generation.provider_foundation.quota import (
    WORKERS_FREE_DAILY_NEURONS,
    estimate_neurons,
    next_workers_reset,
)
from app.core.services.generation.provider_foundation.routes import ROUTES

PNG = b"\x89PNG\r\n\x1a\nsynthetic-image"
CREDS = Credentials("synthetic-test-key", "a" * 32)


class TestPolicy:
    __test__ = False

    async def authorize(self, route):
        assert route in ROUTES.values()


def registry(handler, **kwargs):
    return ProviderRegistry(
        transport=httpx.MockTransport(handler), policy=TestPolicy(), **kwargs
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "route_key", ["cf_flux_klein", "cf_flux_schnell", "cf_glm_flash", "zveno_gemma4"]
)
async def test_fixed_contracts(route_key):
    route = ROUTES[route_key]
    calls = []

    def handle(request):
        calls.append(request)
        assert request.headers["authorization"] == "Bearer synthetic-test-key"
        assert request.extensions["timeout"] == {
            "connect": 5,
            "read": 30,
            "write": 30,
            "pool": 5,
        }
        assert "token" not in request.url.params
        if route.provider == "cloudflare":
            assert (
                str(request.url)
                == f"https://api.cloudflare.com/client/v4/accounts/{'a' * 32}/ai/run/{route.model}"
            )
            if route_key == "cf_flux_klein":
                assert request.headers["content-type"].startswith(
                    "multipart/form-data;"
                )
                assert b'name="prompt"' in request.content
                assert b"test prompt" in request.content
            else:
                payload = json.loads(request.content)
                expected = (
                    {"messages": [{"role": "user", "content": "test prompt"}]}
                    if route.modality == "text"
                    else {"prompt": "test prompt"}
                )
                if route_key == "cf_glm_flash":
                    expected.update(
                        chat_template_kwargs={"enable_thinking": False},
                        max_completion_tokens=160,
                    )
                assert payload == expected
                if route_key == "cf_glm_flash":
                    assert payload["chat_template_kwargs"]["enable_thinking"] is False
                    integer_type = int
                    assert type(payload["max_completion_tokens"]) is integer_type
            result = (
                {"response": "hello"}
                if route.modality == "text"
                else {"image": base64.b64encode(PNG).decode()}
            )
            return httpx.Response(200, json={"success": True, "result": result})
        assert str(request.url) == "https://api.zveno.ai/v1/chat/completions"
        assert json.loads(request.content) == {
            "model": "google/gemma-4-26b-a4b-it:free",
            "messages": [{"role": "user", "content": "test prompt"}],
        }
        return httpx.Response(
            200, json={"choices": [{"message": {"content": "hello"}}]}
        )

    output = await registry(handle).generate(route_key, "test prompt", CREDS)
    assert output == ("hello" if route.modality == "text" else Image(PNG, "image/png"))
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_default_deny_and_preflight():
    def unexpected(request):
        pytest.fail("No network request allowed")

    adapter = ProviderRegistry(transport=httpx.MockTransport(unexpected))
    with pytest.raises(ProviderError, match="verified server-side"):
        await adapter.generate("cf_glm_flash", "hello", CREDS)
    for key in ("unknown", "fusionbrain_legacy", "kandinsky_k6"):
        with pytest.raises(ProviderError):
            await registry(unexpected).generate(key, "hello", CREDS)
    with pytest.raises(ProviderError):
        await registry(unexpected).generate("cf_glm_flash", " ", CREDS)
    with pytest.raises(ProviderError):
        await registry(unexpected).generate(
            "cf_glm_flash", "hello", Credentials("synthetic")
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    ["redirect", "http", "timeout", "json", "empty", "envelope", "base64", "large"],
)
async def test_failure_is_sanitized_without_retry_or_redirect(failure):
    calls = []

    def handle(request):
        calls.append(request)
        if failure == "timeout":
            raise httpx.ReadTimeout(CREDS.token, request=request)
        if failure == "redirect":
            return httpx.Response(
                302, headers={"Location": "https://elsewhere.invalid/"}
            )
        if failure == "http":
            return httpx.Response(401, text=CREDS.token)
        if failure == "json":
            return httpx.Response(200, text=CREDS.token)
        if failure == "large":
            return httpx.Response(200, content=b"x" * (15 * 1024 * 1024 + 1))
        if failure == "empty":
            return httpx.Response(
                200, json={"success": True, "result": {"response": ""}}
            )
        if failure == "base64":
            return httpx.Response(
                200, json={"success": True, "result": {"image": "%%%"}}
            )
        return httpx.Response(200, json={"success": False, "errors": [CREDS.token]})

    route = "cf_flux_schnell" if failure == "base64" else "cf_glm_flash"
    with pytest.raises(ProviderError) as error:
        await registry(handle).generate(route, "hello", CREDS)
    assert CREDS.token not in str(error.value)
    assert error.value.__suppress_context__ or error.value.__context__ is None
    assert len(calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode",
    ["success", "pending", "failed", "unknown", "bad_id", "mime", "redirect_result"],
)
async def test_kandinsky_explicit_status_contract(mode):
    calls = []
    sleeps = []

    async def sleep(seconds):
        sleeps.append(seconds)

    def handle(request):
        calls.append(request)
        base = "https://kandinskyapi.sberdevices.ru/v1/tasks"
        assert request.headers["authorization"] == "Bearer synthetic-test-key"
        if request.method == "POST":
            assert str(request.url) == base + "/k6-image-t2i"
            assert json.loads(request.content) == {
                "censor": True,
                "params": {"query": "hello", "resolution": "1024x1024"},
            }
            return httpx.Response(
                200,
                json={"task_id": "../other" if mode == "bad_id" else "synthetic_123"},
            )
        if request.url.path.endswith("/result"):
            assert mode in {"success", "mime", "redirect_result"}
            if mode == "redirect_result":
                return httpx.Response(
                    307, headers={"Location": "https://elsewhere.invalid"}
                )
            return httpx.Response(
                200,
                content=PNG,
                headers={
                    "content-type": "text/html" if mode == "mime" else "image/png"
                },
            )
        assert str(request.url) == base + "/synthetic_123"
        # Deliberately synthetic: this does NOT claim an upstream status schema.
        state = mode if mode in {"pending", "failed", "unknown"} else "succeeded"
        return httpx.Response(200, json={"synthetic_state": state})

    adapter = registry(
        handle,
        status_decoder=lambda data: data["synthetic_state"],
        max_polls=2,
        sleep=sleep,
    )
    if mode == "success":
        assert await adapter.generate("kandinsky_k6", "hello", CREDS) == Image(
            PNG, "image/png"
        )
        assert len(calls) == 3
    else:
        with pytest.raises(ProviderError):
            await adapter.generate("kandinsky_k6", "hello", CREDS)
    if mode == "pending":
        assert len(calls) == 3
        assert sleeps == [1]
    if mode in {"failed", "unknown"}:
        assert len(calls) == 2
    if mode == "bad_id":
        assert len(calls) == 1


def test_credentials_and_images():
    assert CREDS.token not in repr(CREDS)
    for account in ("../escape", "https://bad.invalid", "a" * 31):
        with pytest.raises(ProviderError):
            Credentials("synthetic", account)
    for token in ("", "a\nb"):
        with pytest.raises(ProviderError):
            Credentials(token)
    for data in (b"", b"<html>", b"x" * (10 * 1024 * 1024 + 1)):
        with pytest.raises(ProviderError):
            image_bytes(data)
    with pytest.raises(ProviderError):
        base64_image("%%%")
    with pytest.raises(ProviderError):
        image_bytes(PNG, "image/jpeg")
    assert image_bytes(b"\xff\xd8\xffsynthetic").mime == "image/jpeg"
    assert image_bytes(b"RIFF0000WEBPsynthetic").mime == "image/webp"


def test_quota_is_account_wide_and_informational():
    assert WORKERS_FREE_DAILY_NEURONS == 10_000
    assert estimate_neurons() is None
    assert {
        route.quota_scope for route in ROUTES.values() if route.provider == "cloudflare"
    } == {"cloudflare-account"}
    assert {route.admission for route in ROUTES.values()} == {
        "trusted-server-policy-required"
    }
    now = datetime(2026, 12, 16, 23, 30, tzinfo=timezone(timedelta(hours=3)))
    assert next_workers_reset(now) == datetime(2026, 12, 17, tzinfo=UTC)
    assert next_workers_reset(datetime(2026, 12, 17, tzinfo=UTC)) == datetime(
        2026, 12, 18, tzinfo=UTC
    )
    with pytest.raises(ValueError):
        next_workers_reset(datetime(2026, 12, 16))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "route_key", [key for key, route in ROUTES.items() if route.enabled]
)
async def test_parent_policy_denial_prevents_every_transport(route_key):
    authorized = []

    class DenyPolicy:
        async def authorize(self, route):
            authorized.append(route.key)
            raise ProviderError("Denied by parent free-only policy")

    def unexpected(request):
        pytest.fail("Denied route must not dispatch")

    adapter = ProviderRegistry(
        transport=httpx.MockTransport(unexpected),
        policy=DenyPolicy(),
        status_decoder=lambda data: "succeeded",
    )
    with pytest.raises(ProviderError, match="Denied by parent"):
        await adapter.generate(route_key, "hello", CREDS)
    assert authorized == [route_key]


@pytest.mark.asyncio
@pytest.mark.parametrize("content", ["Готовая подпись", "", None])
async def test_cloudflare_chat_choices_only_return_final_text(content):
    def handle(request):
        return httpx.Response(
            200,
            json={
                "success": True,
                "result": {
                    "choices": [
                        {
                            "message": {
                                "content": content,
                                "reasoning_content": "private",
                            }
                        }
                    ]
                },
            },
        )

    adapter = registry(handle)
    if content:
        assert await adapter.generate("cf_glm_flash", "hello", CREDS) == content
    else:
        with pytest.raises(ProviderError):
            await adapter.generate("cf_glm_flash", "hello", CREDS)


@pytest.mark.asyncio
@pytest.mark.parametrize("key", ["cf_flux_klein", "cf_flux_schnell"])
async def test_cloudflare_seed_changes_only_explicit_request_field(key):
    from email import policy
    from email.parser import BytesParser

    from app.services.catruler_daily import cat_prompt, slot_image_seeds

    prompt = cat_prompt("20261217-12")
    seeds = slot_image_seeds("20261217-12")
    payloads = []

    def handle(request):
        if key == "cf_flux_klein":
            mime = BytesParser(policy=policy.default).parsebytes(
                f"Content-Type: {request.headers['content-type']}\r\n\r\n".encode()
                + request.content
            )
            fields = {
                part.get_param("name", header="content-disposition"): part.get_payload(
                    decode=True
                ).decode()
                for part in mime.iter_parts()
            }
            if "seed" in fields:
                fields["seed"] = int(fields["seed"])
        else:
            fields = json.loads(request.content)
        payloads.append(fields)
        return httpx.Response(
            200,
            json={"success": True, "result": {"image": base64.b64encode(PNG).decode()}},
        )

    adapter = registry(handle)
    await adapter.generate(key, prompt, CREDS)
    for seed in seeds:
        await adapter.generate(key, prompt, CREDS, seed=seed)
    assert len(set(seeds)) == 4
    assert payloads == [
        {"prompt": prompt},
        *[{"prompt": prompt, "seed": value} for value in seeds],
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "key,seed",
    [
        ("cf_glm_flash", 1),
        ("kandinsky_k6", 1),
        ("cf_flux_klein", True),
        ("cf_flux_schnell", 2**31),
    ],
)
async def test_seed_rejection_precedes_external_request(key, seed):
    def unexpected(_):
        pytest.fail("invalid seed must never dispatch")

    with pytest.raises(ProviderError, match="Unsupported image seed"):
        await registry(unexpected).generate(key, "cat", CREDS, seed=seed)
