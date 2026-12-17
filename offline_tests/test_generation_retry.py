import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import HTTPException

from app.core.services.generation.free_only import FreeStatus
from app.core.services.generation.post_generator import (
    FreeOnlyDenied,
    PostGenerator,
    ProviderError,
)
from app.core.services.generation.quota_denial import DefinitiveQuotaDeniedError
from app.core.services.generation.retry import (
    LONG_DIAGNOSTIC_SECONDS,
    GenerationTransportLimitError,
    RetryBudget,
)
from app.services.model_usage import ModelUsage
from tools.functional import generation


@pytest.mark.asyncio
async def test_five_rungs_without_wall_clock_delays():
    seen = []
    time = [0.0]
    guard = AsyncMock()

    async def pre_send_failure(seconds):
        seen.append(seconds)
        time[0] += seconds
        raise httpx.PoolTimeout("synthetic")

    with pytest.raises(
        GenerationTransportLimitError, match="pool_timeout_before_dispatch"
    ):
        await RetryBudget(LONG_DIAGNOSTIC_SECONDS, clock=lambda: time[0]).run(
            pre_send_failure, before_retry=guard
        )
    assert seen == [5, 10, 30, 120, 600]
    assert guard.await_count == 4


@pytest.mark.asyncio
async def test_caller_budget_clips_and_early_success_stops():
    time = [0.0]
    seen = []

    async def action(seconds):
        seen.append(seconds)
        time[0] += seconds
        if len(seen) == 1:
            raise httpx.ConnectTimeout("synthetic")
        return "ok"

    assert await RetryBudget(8, clock=lambda: time[0]).run(action) == "ok"
    assert seen == [5, 3]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        httpx.ReadTimeout,
        httpx.WriteError,
        httpx.ConnectError,
        httpx.RemoteProtocolError,
    ],
)
async def test_ambiguous_submission_is_not_replayed(failure):
    attempt = AsyncMock(side_effect=failure("synthetic"))
    with pytest.raises(
        GenerationTransportLimitError, match="inference_receipt_unknown"
    ):
        await RetryBudget(765).run(attempt)
    attempt.assert_awaited_once()


@pytest.mark.asyncio
async def test_caller_cancellation_never_becomes_retry():
    attempt = AsyncMock(side_effect=asyncio.CancelledError)
    with pytest.raises(asyncio.CancelledError):
        await RetryBudget(765).run(attempt)
    attempt.assert_awaited_once()


def generator_for(key, *, status=None):
    generator = PostGenerator(
        SimpleNamespace(
            OPEN_ROUTER_API_KEY="", HUGGING_FACE_API_KEY="", POLLEN_API_KEY=""
        ),
        text_model=key,
        image_model=key,
    )
    generator._free_guard.check = AsyncMock(
        return_value=status or FreeStatus("available", "synthetic")
    )
    return generator


@pytest.mark.asyncio
@pytest.mark.parametrize("code", [400, 401, 402, 403, 429, 451, 503])
async def test_concrete_provider_rejection_never_retries(monkeypatch, code):
    attempts = []

    def respond(request):
        attempts.append(request)
        return httpx.Response(code)

    generator = generator_for("or_gemma4_free")
    monkeypatch.setattr(
        generator,
        "_make_client",
        lambda: httpx.AsyncClient(transport=httpx.MockTransport(respond)),
    )
    with pytest.raises(ProviderError, match=str(code)):
        await generator.generate_text("one")
    assert len(attempts) == 1
    assert attempts[0].method == "POST"


@pytest.mark.asyncio
async def test_connect_retry_rechecks_guard_before_second_request(monkeypatch):
    attempted = []

    def respond(request):
        attempted.append(request)
        raise httpx.ConnectTimeout("synthetic")

    generator = generator_for("or_gemma4_free")
    generator._free_guard.check.side_effect = [
        FreeStatus("available", "synthetic"),
        FreeStatus("unsupported", "no_verified_zero_cost_policy"),
    ]
    monkeypatch.setattr(
        generator,
        "_make_client",
        lambda: httpx.AsyncClient(transport=httpx.MockTransport(respond)),
    )
    with pytest.raises(FreeOnlyDenied):
        await generator.generate_text("one")
    assert len(attempted) == 1
    assert generator._free_guard.check.await_count == 2


@pytest.mark.asyncio
async def test_gradio_reopens_only_same_result_read(monkeypatch):
    calls = []

    def respond(request):
        calls.append((request.method, request.url.path))
        if request.method == "POST":
            return httpx.Response(200, json={"event_id": "same-event"})
        if len(calls) == 2:
            raise httpx.ReadTimeout("result pending")
        if len(calls) == 3:
            return httpx.Response(
                200,
                text='event: complete\ndata: [{"url": "https://needchat-img-model.hf.space/gradio_api/file=demo.png"}]\n\n',
            )
        return httpx.Response(200, content=b"synthetic-result")

    generator = generator_for("hf_sd_spaces")
    usage = ModelUsage(None)
    write = AsyncMock()
    monkeypatch.setattr(usage, "_write", write)
    generator.usage = usage
    monkeypatch.setattr(
        generator,
        "_make_client",
        lambda: httpx.AsyncClient(transport=httpx.MockTransport(respond)),
    )
    result, _ = await generator.generate_image("one")
    assert result == b"synthetic-result"
    assert calls == [
        ("POST", "/gradio_api/call/infer"),
        ("GET", "/gradio_api/call/infer/same-event"),
        ("GET", "/gradio_api/call/infer/same-event"),
        ("GET", "/gradio_api/file=demo.png"),
    ]
    write.assert_awaited_once()


@pytest.mark.asyncio
async def test_proven_connect_failure_is_not_an_inference_observation(monkeypatch):
    usage = ModelUsage(None)
    writer = AsyncMock()
    monkeypatch.setattr(usage, "_write", writer)
    from tools.model_usage import model_routes

    request = AsyncMock(side_effect=httpx.ConnectTimeout("synthetic"))
    with pytest.raises(httpx.ConnectTimeout):
        await usage.observe(model_routes()[0], request)
    writer.assert_not_called()


@pytest.mark.parametrize(
    "flags",
    [
        ["--dry-run", "--model", "pollen_flux"],
        ["--opt-in", "--all"],
        ["--opt-in", "--model", "pollen_flux", "--model", "hf_sd_spaces"],
    ],
)
def test_long_cli_requires_explicit_one_model(tmp_path, flags):
    target = tmp_path / "out"
    with pytest.raises(SystemExit) as exc:
        generation.main([*flags, "--long-retries", "--output", str(target)])
    assert exc.value.code == 2
    assert not target.exists()


@pytest.mark.asyncio
async def test_selection_disabled_between_connect_attempts(monkeypatch):
    attempted = []

    def respond(request):
        attempted.append(request)
        raise httpx.PoolTimeout("synthetic")

    generator = generator_for("pollen_flux")
    generator.retry_admission = AsyncMock(side_effect=HTTPException(409))
    monkeypatch.setattr(
        generator,
        "_make_client",
        lambda: httpx.AsyncClient(transport=httpx.MockTransport(respond)),
    )
    with pytest.raises(HTTPException) as exc:
        await generator.generate_image("one")
    assert exc.value.status_code == 409
    generator.retry_admission.assert_awaited_once_with("image", "pollen_flux")
    assert len(attempted) == 1


class _OpenAfterTerminal(httpx.AsyncByteStream):
    def __init__(self, chunks):
        self.chunks = iter(chunks)
        self.closed = False

    def __aiter__(self):
        return self

    async def __anext__(self):
        chunk = next(self.chunks, None)
        assert chunk is not None, "consumer waited for EOF after a terminal event"
        return chunk

    async def aclose(self):
        self.closed = True


@pytest.mark.asyncio
@pytest.mark.parametrize("event", ["complete", "error"])
async def test_gradio_terminal_event_before_eof(monkeypatch, event):
    calls = []
    chunks = [b"event: ", event.encode() + b"\r\n"]
    if event == "complete":
        chunks.extend(
            [
                b'data: [{"url": "https://needchat-img-model.hf.space/',
                b'gradio_api/file=demo.png"}]\r\n\r\n',
            ]
        )
    stream = _OpenAfterTerminal(chunks)

    def respond(request):
        calls.append(request)
        if len(calls) == 1:
            return httpx.Response(200, json={"event_id": "still-open"})
        if len(calls) == 2:
            return httpx.Response(200, stream=stream)
        return httpx.Response(200, content=b"synthetic-result")

    generator = generator_for("hf_sd_spaces")
    monkeypatch.setattr(
        generator,
        "_make_client",
        lambda: httpx.AsyncClient(transport=httpx.MockTransport(respond)),
    )
    if event == "complete":
        assert (await generator.generate_image("one"))[0] == b"synthetic-result"
    else:
        with pytest.raises(ProviderError, match="Spaces error"):
            await generator.generate_image("one")
    assert stream.closed
    assert [r.method for r in calls].count("POST") == 1
    assert [r.url.path for r in calls].count("/gradio_api/call/infer/still-open") == 1


@pytest.mark.asyncio
async def test_inference_telemetry_runs_outside_transport_wait(monkeypatch):
    active = False
    original = RetryBudget.run

    async def instrumented(self, action, **kwargs):
        nonlocal active
        active = True
        try:
            return await original(self, action, **kwargs)
        finally:
            active = False

    monkeypatch.setattr(RetryBudget, "run", instrumented)
    generator = generator_for("or_gemma4_free")

    def respond(request):
        assert active
        return httpx.Response(200, json={"choices": [{"message": {"content": "ok"}}]})

    monkeypatch.setattr(
        generator,
        "_make_client",
        lambda: httpx.AsyncClient(transport=httpx.MockTransport(respond)),
    )
    usage = ModelUsage(None)

    async def safe_write(*args):
        assert not active

    write = AsyncMock(side_effect=safe_write)
    monkeypatch.setattr(usage, "_write", write)
    generator.usage = usage
    assert (await generator.generate_text("one"))[0] == "ok"
    write.assert_awaited_once()


@pytest.mark.asyncio
async def test_definitive_quota_signal_is_not_rewritten_or_retried(monkeypatch):
    generator = generator_for("pollen_flux")
    expected = DefinitiveQuotaDeniedError("pool", "cloudflare")
    handler = AsyncMock(side_effect=expected)
    usage = ModelUsage(None)
    write = AsyncMock()
    monkeypatch.setattr(usage, "_write", write)
    generator.usage = usage
    config = generator._image_registry["pollen_flux"]
    with pytest.raises(DefinitiveQuotaDeniedError) as exc:
        await generator._dispatch(handler, "one", config, object())
    assert exc.value is expected
    handler.assert_awaited_once()
    from app.repositories.model_usage_repo import Blocker

    assert write.await_args.args[-1] == Blocker.PROVIDER_LIMIT
