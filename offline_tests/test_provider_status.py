# ruff: noqa: E402
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI, HTTPException

from app.core.generation_models import EXPLICIT_ENABLE_MODEL_KEYS
from tests.environment import configure_test_settings

configure_test_settings()

from app.api.dependencies.auth import get_current_user
from app.api.dependencies.db import get_db
from app.api.routes import generate as routes
from app.core.services.generation.free_only import FreeStatus
from app.core.services.generation.post_generator import FreeOnlyDenied, PostGenerator
from app.services import generate_service as service


@pytest.fixture(autouse=True)
def available_models(monkeypatch):
    monkeypatch.setattr(
        service.model_availability_service.model_availability_repo,
        "get_overrides",
        AsyncMock(return_value=[]),
    )


@pytest.mark.asyncio
async def test_all_registered_status_is_restricted(monkeypatch):
    user_id = uuid4()
    user = SimpleNamespace(
        text_model_key="or_gemma4_free", image_model_key="hf_sd_spaces", role="admin"
    )
    lookup = AsyncMock(return_value=user)
    monkeypatch.setattr(service.user_repo, "get_by_id", lookup)

    async def status(self, key, *, image=False):
        return FreeStatus(
            "exhausted", "free_request_limit", 42, "2026-12-17T00:00:00+00:00"
        )

    monkeypatch.setattr(PostGenerator, "provider_status", status)
    response = await service.provider_status(object(), user_id)
    lookup.assert_awaited_once()
    assert lookup.await_args.args[1] == user_id
    assert {m.model_key for m in response.models} == {
        key for _, key, _ in PostGenerator(service.get_settings()).registered_models()
    }
    assert len(response.models) == 18
    assert response.models[0].model == "google/gemma-4-26b-a4b-it:free"
    for model in response.models:
        assert model.remaining is None and model.reset_at is None
        assert model.quota_access == "restricted" and not model.eligible
        assert model.quota.access == "restricted"
        assert model.quota.remaining is None


@pytest.mark.asyncio
async def test_status_http_auth_and_current_user(monkeypatch):
    app = FastAPI()
    app.include_router(routes.router, prefix="/generate")

    async def fake_db():
        return object()

    app.dependency_overrides[get_db] = fake_db
    status = AsyncMock(return_value={"models": []})
    monkeypatch.setattr(service, "provider_status", status)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        assert (await client.get("/generate/provider-status")).status_code in (401, 403)
        status.assert_not_awaited()
        user_id = uuid4()

        async def fake_user():
            return SimpleNamespace(id=user_id)

        app.dependency_overrides[get_current_user] = fake_user
        response = await client.get(
            "/generate/provider-status?user_id=other&model=unknown&url=https://invalid&key=synthetic"
        )
        assert response.status_code == 200
        assert status.await_args.kwargs["user_id"] == user_id
        assert set(status.await_args.kwargs) == {"db", "user_id"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method", ["generate_text", "generate_image", "generate_text_image"]
)
async def test_denial_releases_user_reservation(monkeypatch, method):
    user_id, operation_id = uuid4(), uuid4()
    monkeypatch.setattr(service, "_ensure_channel_access", AsyncMock())
    reserve = AsyncMock(return_value=operation_id)
    finalize = AsyncMock()
    monkeypatch.setattr(service, "_reserve_generation", reserve)
    monkeypatch.setattr(service, "_finalize_generation", finalize)
    denied = FreeOnlyDenied(
        "open_router",
        FreeStatus("exhausted", "free_request_limit", 987, "2026-12-17T00:00:00Z"),
    )
    fake = SimpleNamespace(
        generate_text=AsyncMock(side_effect=denied),
        generate_image=AsyncMock(side_effect=denied),
        preflight_pair=AsyncMock(side_effect=denied),
    )
    monkeypatch.setattr(service, "_build_generator", AsyncMock(return_value=fake))
    args = [object(), user_id, "text"]
    if method == "generate_text_image":
        args.append("image")
    with pytest.raises(HTTPException) as error:
        await getattr(service, method)(*args)
    assert error.value.status_code == 503
    assert error.value.detail == {
        "code": "free_only_denied",
        "provider": "open_router",
        "status": "unknown",
        "reason": "zero_cap_live_readiness_unverified",
        "quota_access": "restricted",
    }
    assert reserve.await_args.args[1] == user_id
    finalize.assert_awaited_once_with(args[0], operation_id, consumed=False)
    if method == "generate_text_image":
        fake.generate_text.assert_not_awaited()
        fake.generate_image.assert_not_awaited()


def test_selectable_free_model_preserves_defaults():
    from app.core.generation_models import (
        DEFAULT_IMAGE_MODEL_KEY,
        DEFAULT_TEXT_MODEL_KEY,
        TEXT_MODEL_KEYS,
    )

    assert "or_gemma4_free" in TEXT_MODEL_KEYS
    assert DEFAULT_TEXT_MODEL_KEY == "or_gemini"
    assert DEFAULT_IMAGE_MODEL_KEY == "pollen_flux"


@pytest.mark.asyncio
async def test_service_redacts_exact_and_estimated_independently_of_guard(monkeypatch):
    from app.core.services.generation.quota_visibility import QuotaObservation

    monkeypatch.setattr(
        service.user_repo, "get_by_id", AsyncMock(return_value=SimpleNamespace())
    )
    monkeypatch.setattr(
        PostGenerator,
        "provider_status",
        AsyncMock(return_value=FreeStatus("blocked", "credential_not_hard_zero")),
    )

    async def observe(self, key, *, image=False):
        return QuotaObservation(
            classification="ESTIMATED" if image else "EXACT",
            reason="private",
            scope="account",
            remaining=123,
            remaining_min=12,
            remaining_max=34,
            balance="45.6",
            reset_at="2026-12-17T00:00:00Z",
            approximate=image,
        )

    monkeypatch.setattr(PostGenerator, "collect_quota_status", observe)
    response = await service.provider_status(object(), uuid4())
    for model in response.models:
        assert not model.eligible
        assert model.billing_authorization == (
            "DENIED" if model.model_key in EXPLICIT_ENABLE_MODEL_KEYS else "UNKNOWN"
        )
        assert model.quota.classification == "UNKNOWN"
        assert (
            model.quota.remaining
            is model.quota.remaining_min
            is model.quota.remaining_max
            is None
        )
        assert model.quota.balance is model.quota.reset_at is None
        assert model.quota.reason == (
            "model_disabled"
            if model.model_key in EXPLICIT_ENABLE_MODEL_KEYS
            else "shared_counters_restricted"
        )


@pytest.mark.asyncio
async def test_whole_public_status_independent_of_shared_pool(monkeypatch):
    from app.core.services.generation.quota_visibility import QuotaObservation

    monkeypatch.setattr(
        service.user_repo, "get_by_id", AsyncMock(return_value=SimpleNamespace())
    )
    user_id = uuid4()
    for classification in ("EXACT", "ESTIMATED", "UNKNOWN"):
        responses = []
        for state, reason, remaining in (
            ("exhausted", "free_request_limit", 0),
            ("available", "zero_cap_live_readiness_unverified", 42),
            ("unknown", "invalid_counter", None),
            ("blocked", "model_not_zero_cost", None),
            ("stale", "check_expired", None),
        ):
            monkeypatch.setattr(
                PostGenerator,
                "provider_status",
                AsyncMock(return_value=FreeStatus(state, reason, remaining)),
            )
            monkeypatch.setattr(
                PostGenerator,
                "collect_quota_status",
                AsyncMock(
                    return_value=QuotaObservation(
                        classification=classification,
                        reason=reason,
                        remaining=remaining,
                        remaining_min=remaining,
                        remaining_max=remaining,
                        balance=remaining,
                    )
                ),
            )
            responses.append(
                (await service.provider_status(object(), user_id)).model_dump(
                    mode="json"
                )
            )
        assert all(response == responses[0] for response in responses)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method", ["generate_text", "generate_image", "generate_text_image"]
)
async def test_whole_denial_independent_of_shared_pool(monkeypatch, method):
    monkeypatch.setattr(service, "_ensure_channel_access", AsyncMock())
    monkeypatch.setattr(service, "_reserve_generation", AsyncMock(return_value=uuid4()))
    monkeypatch.setattr(service, "_finalize_generation", AsyncMock())
    responses = []
    for state, reason, remaining in (
        ("exhausted", "free_request_limit", 0),
        ("unknown", "zero_cap_live_readiness_unverified", 42),
        ("unknown", "invalid_counter", None),
    ):
        denied = FreeOnlyDenied("open_router", FreeStatus(state, reason, remaining))
        fake = SimpleNamespace(
            **{
                name: AsyncMock(side_effect=denied)
                for name in ("generate_text", "generate_image", "preflight_pair")
            }
        )
        monkeypatch.setattr(service, "_build_generator", AsyncMock(return_value=fake))
        args = [object(), uuid4(), "text"]
        if method == "generate_text_image":
            args.append("image")
        with pytest.raises(HTTPException) as error:
            await getattr(service, method)(*args)
        responses.append((error.value.status_code, error.value.detail))
        assert denied.status.status == state
    assert all(response == responses[0] for response in responses)


@pytest.mark.parametrize(
    "reason",
    [
        "no_verified_zero_cost_policy",
        "potential_billing",
        "missing_credential",
        "credential_not_hard_zero",
    ],
)
def test_safe_actionable_public_reason(reason):
    status = FreeStatus("blocked", reason, 123)
    assert status.public() == FreeStatus("blocked", reason)


@pytest.mark.asyncio
@pytest.mark.parametrize("classification", ["UNKNOWN", "ESTIMATED"])
async def test_availability_precedes_quota_and_estimates_never_authorize(
    monkeypatch, classification
):
    from app.core.services.generation.quota_visibility import QuotaObservation

    monkeypatch.setattr(
        service.user_repo, "get_by_id", AsyncMock(return_value=SimpleNamespace())
    )
    monkeypatch.setattr(service, "_ensure_channel_access", AsyncMock())
    reserve = AsyncMock(return_value=uuid4())
    release = AsyncMock()
    monkeypatch.setattr(service, "_reserve_generation", reserve)
    monkeypatch.setattr(service, "_finalize_generation", release)
    disabled = SimpleNamespace(
        kind="text", model_key="or_gemini", enabled=False, reason="maintenance"
    )
    lookup = AsyncMock(return_value=[disabled])
    monkeypatch.setattr(
        service.model_availability_service.model_availability_repo,
        "get_overrides",
        lookup,
    )
    metadata = AsyncMock(return_value=FreeStatus("unknown", "verification_failed"))
    quota = AsyncMock(
        return_value=QuotaObservation(
            classification=classification,
            reason="synthetic",
            remaining_min=10,
            remaining_max=20,
        )
    )
    monkeypatch.setattr(PostGenerator, "provider_status", metadata)
    monkeypatch.setattr(PostGenerator, "collect_quota_status", quota)

    # Any accidental network client creation fails immediately, before I/O.
    def no_client(self):
        raise AssertionError("external provider call")

    monkeypatch.setattr(PostGenerator, "_make_client", no_client)
    with pytest.raises(HTTPException) as error:
        await service.generate_text(object(), uuid4(), "prompt")
    assert error.value.detail["code"] == "model_disabled"
    reserve.assert_not_awaited()
    metadata.assert_not_awaited()
    quota.assert_not_awaited()

    # Disabled selected defaults must remain visible, sanitized, and unprobed.
    response = await service.provider_status(object(), uuid4())
    blocked = next(m for m in response.models if m.model_key == "or_gemini")
    assert blocked.status == "blocked" and blocked.reason == "model_disabled"
    assert blocked.billing_authorization == "DENIED" and not blocked.eligible
    assert "or_mistral" not in [call.args[0] for call in metadata.await_args_list]
    assert "or_mistral" not in [call.args[0] for call in quota.await_args_list]
    enabled = next(m for m in response.models if m.model_key == "or_mistral")
    assert enabled.quota.classification == "UNKNOWN"
    assert not enabled.eligible and enabled.billing_authorization == "UNKNOWN"

    # Real dispatch still consults the independent free-only guard, never estimates.
    lookup.return_value = []
    guard = AsyncMock(return_value=FreeStatus("unknown", "verification_failed"))
    from app.core.services.generation.free_only import FreeOnlyGuard

    monkeypatch.setattr(FreeOnlyGuard, "check", guard)
    monkeypatch.setattr(
        PostGenerator,
        "_make_client",
        lambda self: httpx.AsyncClient(
            transport=httpx.MockTransport(lambda request: pytest.fail("unexpected I/O"))
        ),
    )
    quota.reset_mock()
    with pytest.raises(HTTPException) as error:
        await service.generate_text(object(), uuid4(), "prompt")
    assert error.value.detail["code"] == "free_only_denied"
    guard.assert_awaited_once()
    quota.assert_not_awaited()
    release.assert_awaited_once()
    assert release.await_args.kwargs == {"consumed": False}


@pytest.mark.asyncio
async def test_status_ignores_disabled_or_invalid_preferences_and_never_builds_client(
    monkeypatch,
):
    user = SimpleNamespace(text_model_key="invalid", image_model_key="pollen_flux")
    monkeypatch.setattr(service.user_repo, "get_by_id", AsyncMock(return_value=user))
    lookup = AsyncMock(
        return_value=[
            SimpleNamespace(kind="text", model_key="or_gemini", enabled=False),
            SimpleNamespace(kind="image", model_key="pollen_flux", enabled=False),
        ]
    )
    monkeypatch.setattr(
        service.model_availability_service.model_availability_repo,
        "get_overrides",
        lookup,
    )

    def forbidden(*args, **kwargs):
        pytest.fail("status must use local catalog only")

    monkeypatch.setattr(service, "PostGenerator", forbidden)
    monkeypatch.setattr(service, "get_settings", forbidden)
    monkeypatch.setattr(httpx, "AsyncClient", forbidden)
    result = await service.provider_status(object(), uuid4())
    lookup.assert_awaited_once()
    assert len(result.models) == 18
    for model in result.models:
        disabled = (
            model.model_key in {"or_gemini", "pollen_flux"} | EXPLICIT_ENABLE_MODEL_KEYS
        )
        assert model.reason == (
            "model_disabled" if disabled else "zero_cap_live_readiness_unverified"
        )
        assert model.billing_authorization == ("DENIED" if disabled else "UNKNOWN")
        assert model.quota.classification == "UNKNOWN"
        assert model.quota.access == "restricted"
        assert not model.eligible
