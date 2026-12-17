"""Combined real catalog/service/policy tests; all provider I/O is forbidden/mocked."""

import base64
import importlib.util
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from fastapi import HTTPException

from app.core.generation_models import (
    CREDENTIAL_TEXT_MODEL_KEYS,
    EXPLICIT_ENABLE_MODEL_KEYS,
    IMAGE_MODEL_KEYS,
    TEXT_MODEL_KEYS,
)
from app.core.services.generation.free_only import FreeStatus
from app.core.services.generation.post_generator import FreeOnlyDenied, PostGenerator
from app.core.services.generation.provider_foundation.quota import (
    WorkersUsageEvidence,
    workers_account_estimate,
)
from app.core.services.generation.provider_foundation.routes import ROUTES
from app.schemas.user import UserUpdate
from app.services import generate_service as service
from app.services import model_availability_service as policy
from tools.workers_quota_estimate import main as estimate_main

SETTINGS = SimpleNamespace(
    OPEN_ROUTER_API_KEY="",
    HUGGING_FACE_API_KEY="",
    POLLEN_API_KEY="",
    CLOUDFLARE_API_TOKEN="synthetic-secret",
    CLOUDFLARE_ACCOUNT_ID="a" * 32,
    KANDINSKY_LAB_API_KEY="synthetic-secret",
    ZVENOAI_API_KEY="synthetic-secret",
)


def row(kind, key, enabled=False):
    return SimpleNamespace(
        kind=kind,
        model_key=key,
        enabled=enabled,
        reason=None if enabled else "free_unverified",
    )


def load_seed(filename):
    path = Path(__file__).resolve().parents[1] / "alembic/versions" / filename
    spec = importlib.util.spec_from_file_location("offline_seed", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.asyncio
async def test_combined_seed_catalog_and_explicit_enable(monkeypatch):
    old = load_seed("91d4f7a2c830_seed_initial_model_policy.py")
    new = load_seed("a2c7d91e640b_seed_foundation_model_policy.py")
    rows = [row(kind, key) for kind, key, _ in old.SEEDS]
    rows += [row(kind, key) for kind, key in new.SEEDS]
    lookup = AsyncMock(return_value=rows)
    monkeypatch.setattr(policy.model_availability_repo, "get_overrides", lookup)
    assert await policy.get_catalog(object()) == {
        "text_model_keys": ["or_gemma4_free"],
        "image_model_keys": [],
    }
    assert {
        key for _, key in new.SEEDS
    } == EXPLICIT_ENABLE_MODEL_KEYS - CREDENTIAL_TEXT_MODEL_KEYS
    for kind, key in new.SEEDS:
        UserUpdate(**{f"{kind}_model_key": key})
        for snapshot in (rows, []):  # Denied both seeded and before migration.
            lookup.return_value = snapshot
            with pytest.raises(HTTPException) as error:
                await policy.ensure_enabled(object(), {kind: key})
            assert error.value.status_code == 409
        lookup.return_value = [row(kind, key, True)]
        await policy.ensure_enabled(object(), {kind: key})
        assert key in (await policy.get_catalog(object()))[f"{kind}_model_keys"]


@pytest.mark.asyncio
@pytest.mark.parametrize("key", sorted(EXPLICIT_ENABLE_MODEL_KEYS))
@pytest.mark.parametrize("enabled", [False, True])
async def test_real_service_db_gate_then_no_dispatch(monkeypatch, key, enabled):
    kind = "text" if key in CREDENTIAL_TEXT_MODEL_KEYS else ROUTES[key].modality
    user = SimpleNamespace(
        text_model_key=key if kind == "text" else "or_gemini",
        image_model_key=key if kind == "image" else "pollen_flux",
    )
    monkeypatch.setattr(service.user_repo, "get_by_id", AsyncMock(return_value=user))
    monkeypatch.setattr(service, "_ensure_channel_access", AsyncMock())
    monkeypatch.setattr(
        policy.model_availability_repo,
        "get_overrides",
        AsyncMock(return_value=[row(kind, key, enabled)]),
    )
    monkeypatch.setattr(service, "get_settings", lambda: SETTINGS)
    reserve = AsyncMock(return_value=uuid4())
    finalize = AsyncMock()
    monkeypatch.setattr(service, "_reserve_generation", reserve)
    monkeypatch.setattr(service, "_finalize_generation", finalize)
    monkeypatch.setattr(
        httpx, "AsyncClient", lambda **kw: pytest.fail("No provider I/O")
    )
    with pytest.raises(HTTPException) as error:
        await getattr(service, f"generate_{kind}")(object(), uuid4(), "prompt")
    assert error.value.status_code == (503 if enabled else 409)
    assert "synthetic-secret" not in str(error.value.detail)
    assert reserve.await_count == int(enabled)
    assert finalize.await_count == int(enabled)
    if enabled:
        assert error.value.detail["code"] == "free_only_denied"


@pytest.mark.asyncio
async def test_combined_registry_and_pair_preflight(monkeypatch):
    generator = PostGenerator(
        SETTINGS, text_model="cf_glm_flash", image_model="cf_flux_klein"
    )
    assert set(generator._text_registry) == set(TEXT_MODEL_KEYS)
    assert set(generator._image_registry) == set(IMAGE_MODEL_KEYS)
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: pytest.fail("No client"))
    with pytest.raises(FreeOnlyDenied):
        await generator.generate("prompt")
    # Final foundation gate remains denied even if a preflight were bypassed.
    config = generator._text_registry["cf_glm_flash"]
    with pytest.raises(service.ProviderError):
        await generator._generate_foundation("prompt", config, None)


@pytest.mark.asyncio
@pytest.mark.parametrize("key", sorted(EXPLICIT_ENABLE_MODEL_KEYS))
async def test_missing_and_invalid_credentials_unknown(monkeypatch, key):
    generator = PostGenerator(
        SimpleNamespace(
            OPEN_ROUTER_API_KEY="", HUGGING_FACE_API_KEY="", POLLEN_API_KEY=""
        )
    )
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: pytest.fail("No HTTP"))
    image = key not in CREDENTIAL_TEXT_MODEL_KEYS and ROUTES[key].modality == "image"
    status = await generator.provider_status(key, image=image)
    assert not status.allowed and status.reason == (
        "no_verified_zero_cost_policy"
        if key in CREDENTIAL_TEXT_MODEL_KEYS
        else "missing_credential"
    )
    config = (generator._image_registry if image else generator._text_registry)[key]
    config.api_key = "synthetic\nsecret"
    assert not (await generator.provider_status(key, image=image)).allowed
    assert config.api_key not in repr(config)


@pytest.mark.asyncio
@pytest.mark.parametrize("key", ["cf_glm_flash", "cf_flux_klein", "zveno_gemma4"])
@pytest.mark.parametrize("code", [200, 402, 429])
async def test_postgenerator_fixed_transport_offline_only(monkeypatch, key, code):
    """Test-only policy double exercises wiring; production has no allow hook."""
    calls = []

    def respond(request):
        calls.append(request)
        if ROUTES[key].provider == "zveno":
            assert request.url.host == "api.zveno.ai"
            payload = {"choices": [{"message": {"content": "ok"}}]}
        else:
            assert request.url.host == "api.cloudflare.com"
            payload = {
                "success": True,
                "result": {
                    "response": "ok",
                    "image": base64.b64encode(b"\x89PNG\r\n\x1a\nmock").decode(),
                },
            }
        return httpx.Response(code, json=payload)

    generator = PostGenerator(
        SETTINGS,
        text_model=key if ROUTES[key].modality == "text" else "or_gemini",
        image_model=key if ROUTES[key].modality == "image" else "pollen_flux",
    )
    monkeypatch.setattr(
        generator._foundation_policy,
        "status",
        lambda config: FreeStatus("available", "test_only"),
    )
    monkeypatch.setattr(generator._foundation_policy, "authorize", AsyncMock())
    monkeypatch.setattr(
        httpx, "AsyncHTTPTransport", lambda **kw: httpx.MockTransport(respond)
    )
    method = (
        generator.generate_image
        if ROUTES[key].modality == "image"
        else generator.generate_text
    )
    if code == 200:
        output, provider = await method("prompt")
        assert output and provider == ROUTES[key].provider
    else:
        with pytest.raises(service.ProviderError):
            await method("prompt")
    assert len(calls) == 1  # Includes no discovery, plugins, metadata, or fallback.


def test_estimate_conservative_redacted_and_not_authorization(tmp_path, capsys):
    now = datetime(2026, 12, 16, 23, 59, tzinfo=UTC)
    evidence = WorkersUsageEvidence(now, 1234)
    estimate = workers_account_estimate(evidence, now=now)
    assert estimate.classification == "ESTIMATED"
    assert estimate.remaining is None and estimate.remaining_min == 0
    assert estimate.remaining_max == 8766 and estimate.scope == "account"
    assert estimate.reset_at == datetime(2026, 12, 17, tzinfo=UTC)
    assert estimate.redacted().remaining_max is None
    assert "8766" not in estimate.redacted().model_dump_json()
    for invalid in (
        None,
        WorkersUsageEvidence(now, True),
        WorkersUsageEvidence(now - timedelta(seconds=61), 1),
        WorkersUsageEvidence(now, 1, source="local_accounting"),
        WorkersUsageEvidence(now, 1, scope="model"),
    ):
        assert workers_account_estimate(invalid, now=now).classification == "UNKNOWN"
    assert (
        workers_account_estimate(
            evidence, now=now + timedelta(minutes=2)
        ).classification
        == "UNKNOWN"
    )
    report = tmp_path / "report.json"
    report.write_text('{"token":"private-sentinel"}')
    assert estimate_main(["--operator-report", str(report)]) == 0
    output = capsys.readouterr().out
    assert "UNKNOWN" in output and "private-sentinel" not in output


def test_settings_new_secrets_empty_and_redacted():
    from cryptography.fernet import Fernet

    from app.core.settings import Settings

    keys = (
        "CLOUDFLARE_API_TOKEN",
        "CLOUDFLARE_ACCOUNT_ID",
        "KANDINSKY_LAB_API_KEY",
        "ZVENOAI_API_KEY",
    )
    assert all(Settings.model_fields[key].default == "" for key in keys)
    settings = Settings(
        _env_file=None,
        ENCRYPTION_KEY=Fernet.generate_key().decode(),
        **{key: "synthetic-private-sentinel" for key in keys},
    )
    assert "synthetic-private-sentinel" not in repr(settings)
    assert "synthetic-private-sentinel" not in settings.model_dump_json()


@pytest.mark.asyncio
async def test_postgenerator_forwards_klein_seed_without_changing_prompt(monkeypatch):
    payloads = []

    def respond(request):
        payloads.append(request.content)
        return httpx.Response(
            200,
            json={
                "success": True,
                "result": {
                    "image": base64.b64encode(b"\x89PNG\r\n\x1a\nmock").decode()
                },
            },
        )

    generator = PostGenerator(SETTINGS, image_model="cf_flux_klein")
    unsupported = PostGenerator(SETTINGS, image_model="pollen_flux")
    assert generator.supports_image_seed and not unsupported.supports_image_seed
    with pytest.raises(ValueError, match="Unsupported image seed"):
        await unsupported.generate_image("same prompt", seed=42)
    with pytest.raises(FreeOnlyDenied):
        await generator.generate_image("same prompt", seed=42)
    monkeypatch.setattr(
        generator._foundation_policy,
        "status",
        lambda _: FreeStatus("available", "synthetic"),
    )
    monkeypatch.setattr(generator._foundation_policy, "authorize", AsyncMock())
    monkeypatch.setattr(
        httpx, "AsyncHTTPTransport", lambda **_: httpx.MockTransport(respond)
    )
    await generator.generate_image("same prompt", seed=42)
    await generator.generate_image("same prompt")
    seeded, ordinary = payloads
    assert b'name="seed"\r\n\r\n42\r\n' in seeded
    assert b'name="seed"' not in ordinary
    assert all(
        b'name="prompt"\r\n\r\nsame prompt\r\n' in payload for payload in payloads
    )
