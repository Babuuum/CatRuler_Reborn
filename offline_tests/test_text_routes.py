"""Text registry/config/policy contracts only; synthetic inputs and mocked HTTP."""

import json
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import HTTPException

from app.core.generation_models import TEXT_MODEL_KEYS
from app.core.services.generation.free_only import FreeStatus
from app.core.services.generation.post_generator import (
    FreeOnlyDenied,
    PostGenerator,
    ProviderError,
)
from app.core.services.generation.provider_foundation.adapters import (
    Credentials,
    ProviderRegistry,
)
from app.core.services.generation.provider_foundation.adapters import (
    ProviderError as AdapterError,
)
from app.core.services.generation.retry import GenerationTransportLimitError
from app.services import model_availability_service as policy
from tools.functional import generation
from tools.functional.prompts import IMAGE_PROMPTS, TEXT_PROMPTS, text_checks

ROUTES = {
    "cf_glm_flash": ("cloudflare", "@cf/zai-org/glm-4.7-flash"),
    "zveno_gemma4": ("zveno", "google/gemma-4-26b-a4b-it:free"),
    "or_gemma4_free": ("open_router", "google/gemma-4-26b-a4b-it:free"),
    "or_gemini": ("open_router", "google/gemma-3-27b-it:free"),
    "or_mistral": ("open_router", "mistralai/mistral-7b-instruct:free"),
    "hf_deepseek": ("hugging_face", "deepseek-ai/DeepSeek-R1-0528"),
    "hf_llama": ("hugging_face", "meta-llama/Llama-3.1-8B-Instruct"),
    "hf_qwen": ("hugging_face", "Qwen/Qwen2.5-72B-Instruct"),
    "hf_phi": ("hugging_face", "microsoft/Phi-3.5-mini-instruct"),
}
CREDENTIAL_ROUTES = {
    "google_gemini_flash_lite": ("gemini", "gemini-3.1-flash-lite"),
    "gigachat_2": ("gigachat", "GigaChat-2"),
}
ALL_ROUTES = ROUTES | CREDENTIAL_ROUTES
ANSWERS = ("Путь кота самурая", '{"title":"Путь кота", "tags":["кот","самурай"]}')


@pytest.fixture
def generator(monkeypatch):
    settings = {key: "synthetic-only" for key in generation.PROVIDER_ENV}
    settings["CLOUDFLARE_ACCOUNT_ID"] = "a" * 32
    settings["GEMINI_API_KEY"] = "mock-google"
    settings["GIGACHAT_AUTH_KEY"] = "mock-gigachat"
    settings["GIGACHAT_OAUTH_SCOPE"] = "GIGACHAT_API_PERS"
    instance = PostGenerator(SimpleNamespace(**settings))
    monkeypatch.setattr(
        instance,
        "generate_image",
        AsyncMock(side_effect=AssertionError("image dispatch")),
    )
    return instance


def test_exact_text_registry_routes(generator):
    assert set(generator._text_registry) == set(ALL_ROUTES) == set(TEXT_MODEL_KEYS)
    selected = generation.select_models(generator, all_models=True, kind="text")
    assert len(selected) == 11 and all(not image for image, _, _ in selected)
    for _, key, config in selected:
        assert (config.provider, config.model) == ALL_ROUTES[key]
        assert config.provider in generator._text_router
    assert generation.PROMPTS == IMAGE_PROMPTS
    assert not set(TEXT_PROMPTS) & set(IMAGE_PROMPTS)


@pytest.mark.parametrize("key", ALL_ROUTES)
@pytest.mark.asyncio
async def test_real_policy_denies_all_text_dispatch(generator, monkeypatch, key):
    # OpenRouter cannot authorize without metadata. No real I/O or metadata is used.
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda r: httpx.Response(429))
    )
    monkeypatch.setattr(generator, "_make_client", lambda: client)
    handler = AsyncMock(side_effect=AssertionError("inference forbidden"))
    config = generator._text_registry[key]
    with pytest.raises(FreeOnlyDenied):
        async with client:
            await generator._dispatch(handler, TEXT_PROMPTS[0], config, client)
    handler.assert_not_awaited()
    generator.generate_image.assert_not_awaited()


@pytest.mark.parametrize("key", ALL_ROUTES)
@pytest.mark.asyncio
async def test_disabled_text_policy_before_any_provider_activity(
    generator, monkeypatch, tmp_path, key
):
    monkeypatch.setattr(
        policy.model_availability_repo,
        "get_overrides",
        AsyncMock(
            return_value=[
                SimpleNamespace(
                    kind="text", model_key=key, enabled=False, reason="maintenance"
                )
            ]
        ),
    )
    metadata = AsyncMock(side_effect=AssertionError("metadata forbidden"))
    monkeypatch.setattr(generator, "provider_status", metadata)
    with pytest.raises(HTTPException) as error:
        await generation.run(
            tmp_path / "out", generator, db=object(), models=[key], kind="text"
        )
    assert error.value.status_code == 409
    metadata.assert_not_awaited()
    generator.generate_image.assert_not_awaited()
    assert not (tmp_path / "out").exists()


@pytest.mark.parametrize(
    "status",
    [
        FreeStatus("blocked", "potential_billing"),
        FreeStatus("unknown", "no_verified_zero_cost_policy"),
    ],
)
@pytest.mark.asyncio
async def test_denied_text_routes_skipped_without_dispatch(
    generator, monkeypatch, tmp_path, status
):
    monkeypatch.setattr(generation, "require_model", AsyncMock())
    monkeypatch.setattr(generator, "provider_status", AsyncMock(return_value=status))
    text = AsyncMock(side_effect=AssertionError("text dispatch"))
    monkeypatch.setattr(generator, "generate_text", text)
    entries = await generation.run(
        tmp_path / "out", generator, db=object(), all_models=True, kind="text"
    )
    assert len(entries) == 22
    assert all(e["result"] == "skipped" and "artifact" not in e for e in entries)
    text.assert_not_awaited()
    generator.generate_image.assert_not_awaited()


@pytest.mark.asyncio
async def test_text_artifacts_checks_and_no_image_calls(
    generator, monkeypatch, tmp_path
):
    monkeypatch.setattr(generation, "require_model", AsyncMock())
    monkeypatch.setattr(
        generator,
        "provider_status",
        AsyncMock(return_value=FreeStatus("available", "synthetic")),
    )
    text = AsyncMock(side_effect=[(answer, "synthetic") for answer in ANSWERS] * 9)
    monkeypatch.setattr(generator, "generate_text", text)
    output = tmp_path / "out"
    entries = await generation.run(
        output, generator, db=object(), models=list(ROUTES), kind="text"
    )
    assert len(entries) == 18
    assert [call.args[0] for call in text.await_args_list] == list(TEXT_PROMPTS) * 9
    assert all(e["result"] == "saved" and all(e["checks"].values()) for e in entries)
    assert all((output / e["artifact"]).suffix == ".txt" for e in entries)
    assert not any(
        path.suffix in {".png", ".jpg", ".webp"} for path in output.iterdir()
    )
    assert "<img " not in (output / "report.html").read_text()
    assert "Checks:" in (output / "report.html").read_text()
    generator.generate_image.assert_not_awaited()


@pytest.mark.parametrize(
    "content,index,accepted",
    [
        (ANSWERS[0], 1, True),
        (ANSWERS[1], 2, True),
        ("", 1, False),
        ("English title", 1, False),
        ("Заголовок\nПояснение", 1, False),
        ("```json\n{}\n```", 2, False),
        ("{}", 2, False),
        ("null", 2, False),
        (ANSWERS[0], 2, False),
    ],
)
def test_separate_prompt_acceptance(content, index, accepted):
    assert all(text_checks(content, index).values()) == accepted


@pytest.mark.parametrize("kind", ["text", "image"])
def test_cli_kind_plan_no_credentials(generator, monkeypatch, tmp_path, kind):
    monkeypatch.setattr(
        generation,
        "os",
        SimpleNamespace(
            environ=SimpleNamespace(get=lambda *a: pytest.fail("credential read"))
        ),
    )
    assert (
        generation.main(
            ["--dry-run", "--all", "--kind", kind, "--output", str(tmp_path / "out")]
        )
        == 0
    )
    entries = json.loads((tmp_path / "out/manifest.json").read_text())
    assert len(entries) == (22 if kind == "text" else 14)
    assert all(e["kind"] == kind and e["result"] == "planned" for e in entries)
    with pytest.raises(ValueError):
        generation.select_models(generator, ["cf_flux_klein"], kind="text")


class FixturePolicy:
    async def authorize(self, route):
        assert route.modality == "text"  # Test-only transport authorization.


@pytest.mark.parametrize(
    "result",
    [
        {"response": ANSWERS[0]},
        {
            "choices": [
                {"message": {"content": ANSWERS[0], "reasoning_content": "ignored"}}
            ]
        },
    ],
)
@pytest.mark.asyncio
async def test_glm_healthy_shapes(result):
    def respond(request):
        assert json.loads(request.content) == {
            "messages": [{"role": "user", "content": TEXT_PROMPTS[0]}],
            "chat_template_kwargs": {"enable_thinking": False},
            "max_completion_tokens": 160,
        }
        return httpx.Response(200, json={"success": True, "result": result})

    registry = ProviderRegistry(
        transport=httpx.MockTransport(respond), policy=FixturePolicy()
    )
    assert (
        await registry.generate(
            "cf_glm_flash", TEXT_PROMPTS[0], Credentials("synthetic", "a" * 32)
        )
        == ANSWERS[0]
    )


@pytest.mark.parametrize(
    "failure", ["invalid_json", "empty", "reasoning", "timeout", "429"]
)
@pytest.mark.asyncio
async def test_glm_failures_no_retry_or_fallback(failure):
    calls = []

    def respond(request):
        calls.append(request)
        if failure == "timeout":
            raise httpx.ReadTimeout("synthetic", request=request)
        if failure == "429":
            return httpx.Response(429)
        if failure == "invalid_json":
            return httpx.Response(200, content=b"not-json")
        result = (
            {"response": "  "}
            if failure == "empty"
            else {"choices": [{"message": {"reasoning_content": "private-reasoning"}}]}
        )
        return httpx.Response(200, json={"success": True, "result": result})

    registry = ProviderRegistry(
        transport=httpx.MockTransport(respond), policy=FixturePolicy()
    )
    with pytest.raises(AdapterError):
        await registry.generate(
            "cf_glm_flash", TEXT_PROMPTS[0], Credentials("synthetic", "a" * 32)
        )
    assert len(calls) == 1


@pytest.mark.parametrize("key", ["zveno_gemma4", "or_gemma4_free"])
@pytest.mark.parametrize("failure", [None, "timeout", "429"])
@pytest.mark.asyncio
async def test_exact_gemma_free_payload_no_paid_fallback(generator, key, failure):
    calls = []

    def respond(request):
        calls.append(request)
        assert request.url.host == (
            "api.zveno.ai" if key.startswith("zveno") else "openrouter.ai"
        )
        assert json.loads(request.content) == {
            "model": "google/gemma-4-26b-a4b-it:free",
            "messages": [{"role": "user", "content": TEXT_PROMPTS[0]}],
        }
        if failure == "timeout":
            raise httpx.ReadTimeout("synthetic", request=request)
        return httpx.Response(
            429 if failure else 200,
            json={"choices": [{"message": {"content": ANSWERS[0]}}]},
        )

    transport = httpx.MockTransport(respond)
    if key.startswith("zveno"):
        registry = ProviderRegistry(transport=transport, policy=FixturePolicy())
        action = registry.generate(key, TEXT_PROMPTS[0], Credentials("synthetic"))
    else:
        client = httpx.AsyncClient(transport=transport)
        action = generator._generate_openai_compat(
            TEXT_PROMPTS[0], generator._text_registry[key], client
        )
    try:
        if failure:
            with pytest.raises(
                (AdapterError, ProviderError, GenerationTransportLimitError)
            ):
                await action
        else:
            assert await action == ANSWERS[0]
    finally:
        if key.startswith("or_"):
            await client.aclose()
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_paid_openrouter_id_rejected_without_metadata(generator):
    config = replace(
        generator._text_registry["or_gemma4_free"], model="google/gemma-4-26b-a4b-it"
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda r: pytest.fail("HTTP forbidden"))
    ) as client:
        status = await generator._free_guard.check(config, client)
    assert not status.allowed and status.reason == "potential_billing"


@pytest.mark.parametrize("failure", ["acceptance", "timeout", "429"])
@pytest.mark.asyncio
async def test_text_failed_cases_report_without_images(
    generator, monkeypatch, tmp_path, failure
):
    monkeypatch.setattr(generation, "require_model", AsyncMock())
    monkeypatch.setattr(
        generator,
        "provider_status",
        AsyncMock(return_value=FreeStatus("available", "synthetic")),
    )
    text = AsyncMock(return_value=("English only", "synthetic"))
    if failure == "timeout":
        text.side_effect = TimeoutError
    elif failure == "429":
        text.side_effect = ProviderError("open_router", "HTTP 429")
    monkeypatch.setattr(generator, "generate_text", text)
    output = tmp_path / "out"
    entries = await generation.run(
        output, generator, db=object(), models=["or_gemma4_free"], kind="text"
    )
    assert all(e["result"] == "failed" for e in entries)
    assert all(
        e["reason"]
        == {
            "acceptance": "text_acceptance_failed",
            "timeout": "hard_time_limit",
            "429": "generation_failed",
        }[failure]
        for e in entries
    )
    assert all(("artifact" in e) == (failure == "acceptance") for e in entries)
    assert text.await_count == 2  # One attempt per distinct canonical prompt.
    generator.generate_image.assert_not_awaited()


@pytest.mark.parametrize("key", CREDENTIAL_ROUTES)
@pytest.mark.asyncio
async def test_credential_route_missing_row_and_enabled_row_no_dispatch(
    generator, monkeypatch, key
):
    overrides = AsyncMock(return_value=[])
    monkeypatch.setattr(policy.model_availability_repo, "get_overrides", overrides)
    assert key not in (await policy.get_catalog(object()))["text_model_keys"]
    with pytest.raises(HTTPException) as error:
        await policy.ensure_enabled(object(), {"text": key})
    assert error.value.status_code == 409
    assert error.value.detail["reason"] == "free_unverified"

    overrides.return_value = [SimpleNamespace(kind="text", model_key=key, enabled=True)]
    assert key in (await policy.get_catalog(object()))["text_model_keys"]
    await policy.ensure_enabled(object(), {"text": key})
    generator._text_model = key
    monkeypatch.setattr(
        generator, "_make_client", lambda: pytest.fail("HTTP forbidden")
    )
    for action in (generator.generate_text, generator.generate):
        with pytest.raises(FreeOnlyDenied, match="no_verified_zero_cost_policy"):
            await action("cat")


def test_additional_credentials_redacted_and_distinct():
    from app.core.settings import Settings

    settings = Settings(
        _env_file=None,
        ENCRYPTION_KEY="AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        GEMINI_API_KEY="fixture-google-secret",
        GIGACHAT_AUTH_KEY="fixture-gigachat-secret",
        GIGACHAT_OAUTH_SCOPE=None,
    )
    for secret in ("fixture-google-secret", "fixture-gigachat-secret"):
        assert secret not in repr(settings)
        assert secret not in str(settings.model_dump())
    generator = PostGenerator(settings)
    assert generator._text_registry["or_gemini"].provider == "open_router"
    assert generator._text_registry["google_gemini_flash_lite"].provider == "gemini"
    assert generator._text_registry["gigachat_2"].extra["scope"] is None
    assert not any("fusionbrain" in key for _, key, _ in generator.registered_models())
