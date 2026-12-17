"""Local integration boundary: real runner, dispatch, handlers and HTTP decoders."""

import asyncio
import json
from time import perf_counter
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from app.core.services.generation import post_generator as dispatch
from app.core.services.generation.free_only import FreeStatus
from app.core.services.generation.post_generator import PostGenerator
from app.core.services.generation.provider_foundation.adapters import ProviderRegistry
from offline_tests.test_text_routes import ANSWERS, ROUTES
from tools.functional import generation
from tools.functional.prompts import TEXT_PROMPTS, text_checks


@pytest.fixture
def boundary(monkeypatch):
    """Inject only policy and transport; never replace generate/dispatch/handlers."""
    settings = {key: "synthetic-only" for key in generation.PROVIDER_ENV}
    settings["CLOUDFLARE_ACCOUNT_ID"] = "a" * 32
    instance = PostGenerator(SimpleNamespace(**settings))
    calls = []
    authorized = []

    class LocalPolicy:
        def status(self, config):
            authorized.append(config.model)
            return FreeStatus("available", "test_fixture_only")

        async def check(self, config, client):
            return self.status(config)

        async def authorize(self, route):
            assert route.key == instance._text_model
            authorized.append(route.model)

    local_policy = LocalPolicy()
    monkeypatch.setattr(instance, "_free_guard", local_policy)
    monkeypatch.setattr(instance, "_foundation_policy", local_policy)
    policy = AsyncMock()
    monkeypatch.setattr(generation, "require_model", policy)

    def install(respond):
        def record(request):
            calls.append(request)
            return respond(request)

        transport = httpx.MockTransport(record)
        monkeypatch.setattr(
            instance,
            "_make_client",
            lambda: httpx.AsyncClient(
                transport=transport, timeout=httpx.Timeout(30, connect=5)
            ),
        )

        def registry(*, transport, policy):
            # Keep the real foundation registry and its complete decode path.
            assert policy is local_policy
            assert isinstance(transport, dispatch._GenerationFoundationTransport)
            transport._transport = httpx.MockTransport(record)
            return ProviderRegistry(transport=transport, policy=policy)

        monkeypatch.setattr(dispatch, "ProviderRegistry", registry)

    return instance, install, calls, authorized, policy


def expected_url(key):
    provider, model = ROUTES[key]
    if provider == "cloudflare":
        return (
            "https://api.cloudflare.com/client/v4/accounts/"
            f"{'a' * 32}/ai/run/{model}"
        )
    return {
        "zveno": "https://api.zveno.ai/v1/chat/completions",
        "open_router": "https://openrouter.ai/api/v1/chat/completions",
        "hugging_face": "https://router.huggingface.co/v1/chat/completions",
    }[provider]


@pytest.mark.parametrize("key", ROUTES)
@pytest.mark.parametrize(
    "outcome",
    [
        "success",
        "empty",
        "reasoning",
        "wrapper",
        "commentary",
        "malformed",
        "malformed_shape",
        "timeout",
        "429",
    ],
)
@pytest.mark.asyncio
async def test_all_text_contracts_through_runner(boundary, tmp_path, key, outcome):
    instance, install, calls, authorized, policy = boundary

    def respond(request):
        index = len(calls) - 1
        assert index < 2, "retry or fallback is forbidden"
        assert request.method == "POST"
        assert str(request.url) == expected_url(key)
        payload = {"messages": [{"role": "user", "content": TEXT_PROMPTS[index]}]}
        if key != "cf_glm_flash":
            payload["model"] = ROUTES[key][1]
        assert json.loads(request.content) == payload
        assert 0 < request.extensions["timeout"]["connect"] < 5
        assert request.extensions["timeout"]["read"] <= 5
        if outcome == "timeout":
            raise httpx.ReadTimeout("synthetic", request=request)
        if outcome == "429":
            return httpx.Response(429)
        if outcome == "malformed_shape":
            return httpx.Response(200, json={"choices": []})
        if outcome == "malformed":
            return httpx.Response(200, content=b"not-json")
        message = {
            "content": ANSWERS[index] if outcome == "success" else "  ",
            "reasoning_content": "Нужно придумать заголовок",
        }
        if outcome in {"wrapper", "commentary"}:
            message["content"] = (
                "<think>Нужно придумать заголовок</think>"
                if outcome == "wrapper"
                else "Вот ваш заголовок"
            )
        if outcome == "reasoning":
            del message["content"]
        body = {"choices": [{"message": message}]}
        if key == "cf_glm_flash":
            body = {"success": True, "result": body}
        return httpx.Response(200, json=body)

    install(respond)
    output = tmp_path / "out"
    entries = await generation.run(
        output, instance, db=object(), models=[key], kind="text"
    )
    assert len(calls) == len(entries) == 2  # Exactly one request per canonical prompt.
    # Assert outside the runner too: its broad error reporting must not swallow
    # a failed transport assertion and make a negative case appear successful.
    for index, request in enumerate(calls):
        assert request.method == "POST" and str(request.url) == expected_url(key)
        payload = {"messages": [{"role": "user", "content": TEXT_PROMPTS[index]}]}
        if key != "cf_glm_flash":
            payload["model"] = ROUTES[key][1]
        assert json.loads(request.content) == payload
        assert 0 < request.extensions["timeout"]["connect"] < 5
        assert request.extensions["timeout"]["read"] <= 5
    assert instance._text_model == key
    assert authorized and set(authorized) == {ROUTES[key][1]}
    assert policy.await_count == 5
    assert json.loads((output / "manifest.json").read_text()) == entries
    for index, entry in enumerate(entries):
        assert (entry["registry_key"], entry["provider"], entry["model"]) == (
            key,
            *ROUTES[key],
        )
        assert entry["prompt"] == TEXT_PROMPTS[index]
        assert 0 <= entry["elapsed_seconds"] < generation.HARD_SECONDS
        assert not entry["soft_time_limit_exceeded"]
        if outcome == "success":
            assert entry["result"] == "saved" and all(entry["checks"].values())
            assert (output / entry["artifact"]).read_bytes() == ANSWERS[index].encode()
            assert entry["artifact"].startswith(f"text-m1-p{index + 1}-")
        else:
            assert entry["result"] == "failed"
            if "artifact" in entry:
                assert outcome in {"empty", "wrapper", "commentary"}
                expected = {
                    "empty": "  ",
                    "wrapper": "<think>Нужно придумать заголовок</think>",
                    "commentary": "Вот ваш заголовок",
                }[outcome]
                assert (output / entry["artifact"]).read_bytes() == expected.encode()
                assert entry["reason"] == "text_acceptance_failed"
            else:
                assert entry["reason"] == "generation_failed"
    assert all(path.suffix in {".txt", ".json", ".html"} for path in output.iterdir())


@pytest.mark.parametrize(
    "title",
    [
        "<think>Нужно придумать заголовок</think>",
        "Нужно придумать заголовок",
        "Давайте подумаем о коте",
        "Вот ваш заголовок",
        "Конечно вот заголовок",
        "Заголовок: Путь кота",
        '"Путь кота"',
        "**Путь кота**",
        "```Путь кота```",
        "Путь кота\nПояснение",
        "Путь cat",
        "Кот",
        " ".join(["кот"] * 9),
        "я" * 119 + " кот",
    ],
)
@pytest.mark.parametrize("index", [1, 2])
def test_title_rejects_recognizable_wrappers_reasoning_and_commentary(title, index):
    content = title if index == 1 else json.dumps({"title": title, "tags": ["a", "b"]})
    assert not all(text_checks(content, index).values())


@pytest.mark.parametrize(
    "title", ["Путь кота", "Кот-самурай хранит покой", "Кот " + "я" * 116]
)
@pytest.mark.parametrize("index", [1, 2])
def test_bounded_plain_russian_title(title, index):
    content = title if index == 1 else json.dumps({"title": title, "tags": ["a", "b"]})
    assert all(text_checks(content, index).values())


def test_text_dry_run_never_accesses_credentials_db_or_providers(monkeypatch, tmp_path):
    def forbidden(*args, **kwargs):
        pytest.fail("dry-run touched an effect boundary")

    monkeypatch.setattr(
        generation, "os", SimpleNamespace(environ=SimpleNamespace(get=forbidden))
    )
    monkeypatch.setattr(generation, "policy_database", forbidden)
    monkeypatch.setattr(generation, "require_model", forbidden)
    monkeypatch.setattr(PostGenerator, "provider_status", forbidden)
    monkeypatch.setattr(PostGenerator, "generate_text", forbidden)
    monkeypatch.setattr(PostGenerator, "_make_client", forbidden)
    assert (
        generation.main(
            ["--dry-run", "--all", "--kind", "text", "--output", str(tmp_path / "out")]
        )
        == 0
    )
    entries = json.loads((tmp_path / "out/manifest.json").read_text())
    assert {(e["registry_key"], e["prompt"]) for e in entries} == {
        (key, prompt)
        for key in (*ROUTES, "google_gemini_flash_lite", "gigachat_2")
        for prompt in TEXT_PROMPTS
    }
    assert all(e["result"] == "planned" and "artifact" not in e for e in entries)
    assert {p.name for p in (tmp_path / "out").iterdir()} == {
        "report.html",
        "manifest.json",
    }


@pytest.mark.asyncio
async def test_text_real_dispatch_is_cancelled_at_hard_bound(
    boundary, monkeypatch, tmp_path
):
    instance, install, calls, _, _ = boundary
    install(lambda request: pytest.fail("unexpected synchronous transport"))
    cancelled = []

    async def stalled(request):
        calls.append(request)
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.append(request)

    monkeypatch.setattr(
        instance,
        "_make_client",
        lambda: httpx.AsyncClient(transport=httpx.MockTransport(stalled)),
    )
    monkeypatch.setattr(generation, "HARD_SECONDS", 0.03)
    started = perf_counter()
    entries = await generation.run(
        tmp_path / "out", instance, db=object(), models=["hf_qwen"]
    )
    assert perf_counter() - started < 1
    assert len(calls) == len(cancelled) == 2
    assert all(
        e["result"] == "failed"
        and e["reason"] == "hard_time_limit"
        and "artifact" not in e
        for e in entries
    )
    assert all(0.02 <= e["elapsed_seconds"] < 0.5 for e in entries)
