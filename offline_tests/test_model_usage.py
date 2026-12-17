import asyncio
from datetime import UTC, date, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from app.core.services.generation.free_only import FreeStatus
from app.core.services.generation.post_generator import FreeOnlyDenied, PostGenerator
from app.repositories import model_usage_repo as repo
from app.services.model_usage import ModelUsage
from tools.model_usage import model_routes


def test_moscow_rollover_uses_unambiguous_aware_times():
    assert repo.period(datetime(2030, 1, 31, 20, 59, tzinfo=UTC)) == (
        date(2030, 1, 31),
        date(2030, 1, 1),
    )
    assert repo.period(datetime(2030, 1, 31, 21, 0, tzinfo=UTC)) == (
        date(2030, 2, 1),
        date(2030, 2, 1),
    )
    with pytest.raises(ValueError):
        repo.period(datetime(2030, 2, 1))


def test_identity_distinguishes_the_same_gemma_on_two_provider_routes():
    routes = {route.model_key: route for route in model_routes()}
    a, b = routes["or_gemma4_free"], routes["zveno_gemma4"]
    assert a.canonical_model == b.canonical_model and a != b
    assert {route.kind for route in routes.values()} == {"image", "text"}


@pytest.mark.asyncio
async def test_transport_timeout_is_an_attempt_not_an_observed_response(monkeypatch):
    usage = ModelUsage(None)
    write = AsyncMock()
    monkeypatch.setattr(usage, "_write", write)
    route = model_routes()[0]
    failure = httpx.ReadTimeout("privacy-sensitive example")
    request = AsyncMock(side_effect=failure)
    with pytest.raises(httpx.ReadTimeout):
        await usage.observe(route, request)
    request.assert_awaited_once()
    write.assert_awaited_once()
    operation, tracked, _, at, observed, reason = write.await_args.args
    assert (operation, tracked, observed, reason) == (
        repo.finish,
        route,
        False,
        repo.Blocker.TRANSPORT_UNKNOWN,
    )
    assert at.utcoffset() is not None


@pytest.mark.asyncio
async def test_provider_429_observed_even_when_denied(monkeypatch):
    usage = ModelUsage(None)
    write = AsyncMock()
    monkeypatch.setattr(usage, "_write", write)
    route = model_routes()[0]
    response = httpx.Response(429)
    assert await usage.observe(route, AsyncMock(return_value=response)) is response
    write.assert_awaited_once()
    operation, tracked, _, _, observed, reason = write.await_args.args
    assert (operation, tracked, observed, reason) == (
        repo.finish,
        route,
        True,
        repo.Blocker.PROVIDER_LIMIT,
    )


@pytest.mark.asyncio
async def test_observability_failure_does_not_change_provider_result():
    def unavailable():
        raise OSError("private DB connection diagnostic")

    response = httpx.Response(200)
    usage = ModelUsage(unavailable)
    assert (
        await usage.observe(model_routes()[0], AsyncMock(return_value=response))
        is response
    )


@pytest.mark.asyncio
async def test_free_only_denial_does_not_count_an_attempt(monkeypatch):
    generator = PostGenerator(
        SimpleNamespace(
            OPEN_ROUTER_API_KEY="", HUGGING_FACE_API_KEY="", POLLEN_API_KEY=""
        )
    )
    usage = ModelUsage(None)
    write = AsyncMock()
    monkeypatch.setattr(usage, "_write", write)
    generator.usage = usage
    config = generator._image_registry["pollen_flux"]
    handler = AsyncMock()
    monkeypatch.setattr(
        generator._free_guard,
        "check",
        AsyncMock(
            return_value=FreeStatus("unsupported", "no_verified_zero_cost_policy")
        ),
    )
    with pytest.raises(FreeOnlyDenied):
        await generator._dispatch(handler, "prompt", config, object())
    handler.assert_not_called()
    write.assert_awaited_once_with(
        repo.block, generator._usage_route(config), repo.Blocker.FREE_POLICY
    )


@pytest.mark.asyncio
async def test_cancellation_after_handoff_preserves_unknown_and_propagates(monkeypatch):
    usage = ModelUsage(None)
    recorded = AsyncMock()
    monkeypatch.setattr(usage, "_write", recorded)
    handed_off = asyncio.Event()

    async def request():
        handed_off.set()
        await asyncio.Event().wait()

    task = asyncio.create_task(usage.observe(model_routes()[0], request))
    await handed_off.wait()
    recorded.assert_not_awaited()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert recorded.await_args.args[-2:] == (False, repo.Blocker.TRANSPORT_UNKNOWN)


@pytest.mark.asyncio
async def test_terminal_result_failure_does_not_count_another_inference(monkeypatch):
    generator = PostGenerator(
        SimpleNamespace(
            OPEN_ROUTER_API_KEY="", HUGGING_FACE_API_KEY="", POLLEN_API_KEY=""
        )
    )
    usage = ModelUsage(None)
    write = AsyncMock()
    monkeypatch.setattr(usage, "_write", write)
    generator.usage = usage
    config = generator._image_registry["pollen_flux"]
    monkeypatch.setattr(
        generator._free_guard,
        "check",
        AsyncMock(return_value=FreeStatus("available", "fixture")),
    )

    async def bad_result(prompt, route, client):
        await generator._infer_request(
            route, AsyncMock(return_value=httpx.Response(200)), "unused"
        )
        raise ValueError("unparsed response contains private material")

    with pytest.raises(ValueError):
        await generator._dispatch(bad_result, "prompt", config, object())
    assert [call.args[0] for call in write.await_args_list] == [repo.finish, repo.block]
    assert write.await_args_list[-1].args[-1] == repo.Blocker.PROVIDER_RESULT_FAILURE
