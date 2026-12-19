import asyncio
import base64
import sys
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from cryptography.fernet import Fernet

from app.core.services.generation.post_generator import (
    FreeOnlyDenied,
    PostGenerator,
    ProviderError,
)
from app.core.services.posters.poster import Platform
from app.core.settings import Settings
from app.services.catruler_daily import publish_slot
from app.services.catruler_workers_free import DailyWorkersFreePolicy
from tools import vk_daily

ACCOUNT = "a" * 32
NOW = datetime.now(UTC)


def evidence(**overrides):
    fields = {
        "provider": "cloudflare",
        "account_id": ACCOUNT,
        "dashboard_status": "free",
        "machine_status": "unverified",
        "dashboard_observed_at": NOW - timedelta(seconds=3),
    }
    return SimpleNamespace(**(fields | overrides))


def generator(read, **settings_overrides):
    fields = {
        "CLOUDFLARE_API_TOKEN": "fixture",
        "CLOUDFLARE_ACCOUNT_ID": ACCOUNT,
    }
    options = Settings(
        _env_file=None,
        ENCRYPTION_KEY=Fernet.generate_key().decode(),
        **(fields | settings_overrides),
    )
    instance = PostGenerator(
        options, text_model="cf_glm_flash", image_model="cf_flux_klein"
    )
    instance._bind_daily_workers_free(
        DailyWorkersFreePolicy(ACCOUNT, read, clock=lambda: NOW)
    )
    return instance


@pytest.mark.parametrize(
    "row",
    [
        None,
        evidence(account_id="b" * 32),
        evidence(dashboard_status="paid"),
        evidence(dashboard_status="unknown"),
        evidence(machine_status="paid"),
        evidence(dashboard_observed_at=NOW - timedelta(hours=24)),
        evidence(dashboard_observed_at=NOW + timedelta(seconds=1)),
    ],
)
def test_denial_never_builds_provider_transport(monkeypatch, row):
    monkeypatch.setattr(
        httpx, "AsyncHTTPTransport", lambda **_: pytest.fail("provider transport")
    )
    instance = generator(AsyncMock(return_value=row))
    with pytest.raises(FreeOnlyDenied):
        asyncio.run(instance.generate_text("one prompt"))


def test_database_unavailable_and_credential_mismatch_denial(monkeypatch):
    monkeypatch.setattr(
        httpx, "AsyncHTTPTransport", lambda **_: pytest.fail("provider transport")
    )
    unavailable = generator(AsyncMock(side_effect=RuntimeError("private")))
    wrong = generator(
        AsyncMock(return_value=evidence()), CLOUDFLARE_ACCOUNT_ID="b" * 32
    )
    for instance in [unavailable, wrong]:
        with pytest.raises(FreeOnlyDenied):
            asyncio.run(instance.generate_image("one prompt", seed=2))


def test_real_transport_boundary_only_caption_and_four_direct_images(
    monkeypatch, tmp_path
):
    post_calls = []
    requests = []

    def respond(request):
        requests.append(request)
        model = request.url.path.rsplit("/", 1)[-1]
        if model == "glm-4.7-flash":
            return httpx.Response(
                200, json={"success": True, "result": {"response": "Кот"}}
            )
        image = b"\xff\xd8\xff" + bytes([len(requests)]) * 12
        return httpx.Response(
            200,
            json={
                "success": True,
                "result": {"image": base64.b64encode(image).decode()},
            },
        )

    monkeypatch.setattr(
        httpx, "AsyncHTTPTransport", lambda **_: httpx.MockTransport(respond)
    )
    read = AsyncMock(return_value=evidence())
    instance = generator(read)
    admission = AsyncMock()
    instance.retry_admission = admission

    class Poster:
        def __init__(self, _platform):
            pass

        async def publish_gallery(self, caption, images, *, guid):
            post_calls.append(guid)
            assert caption == "Кот" and len(set(images)) == 4
            return SimpleNamespace(
                success=True,
                unknown_outcome=False,
                post_id="42",
                post_url="https://vk.com/wall-1_42",
            )

    async def perform():
        channel = uuid4()
        platform = Platform("vk", "1", "vk-test", "photo-test")
        for expect in ("published", "slot_already_claimed"):
            result = await publish_slot(
                "20261220-12",
                channel,
                tmp_path / "state",
                instance,
                platform,
                adapter_factory=Poster,
                publication_admission=instance._daily_workers_free_policy.evidence,
            )
            assert result["status"] == expect

    asyncio.run(perform())
    assert len(post_calls) == 1
    assert len(requests) == 5
    assert all(
        r.method == "POST" and r.url.host == "api.cloudflare.com" and not r.url.query
        for r in requests
    )
    assert all(f"/accounts/{ACCOUNT}/ai/run/@cf/" in r.url.path for r in requests)
    assert [r.url.path.rsplit("/", 1)[-1] for r in requests] == ["glm-4.7-flash"] + [
        "flux-2-klein-4b"
    ] * 4
    assert admission.await_count == 5
    assert read.await_count >= 5


@pytest.mark.parametrize("error", [httpx.ReadTimeout, httpx.ConnectTimeout])
def test_one_actual_attempt_even_on_unknown_or_presend_failure(monkeypatch, error):
    requests = []

    def respond(request):
        requests.append(request)
        raise error("synthetic transport result")

    monkeypatch.setattr(
        httpx, "AsyncHTTPTransport", lambda **_: httpx.MockTransport(respond)
    )
    instance = generator(AsyncMock(return_value=evidence()))
    with pytest.raises(ProviderError):
        asyncio.run(instance.generate_text("one prompt"))
    assert len(requests) == 1


def test_revocation_between_caption_and_first_frame_has_no_fallback(monkeypatch):
    row = evidence()
    requests = []

    def respond(request):
        requests.append(request)
        row.dashboard_status = "unknown"
        return httpx.Response(
            200, json={"success": True, "result": {"response": "Кот"}}
        )

    monkeypatch.setattr(
        httpx, "AsyncHTTPTransport", lambda **_: httpx.MockTransport(respond)
    )
    instance = generator(AsyncMock(return_value=row))

    async def stages():
        assert (await instance.generate_text("one prompt"))[0] == "Кот"
        with pytest.raises(FreeOnlyDenied):
            await instance.generate_image("one prompt", seed=42)

    asyncio.run(stages())
    assert len(requests) == 1


@pytest.mark.parametrize(
    ("trial", "expected"),
    [
        ("", "invalid_trial_date"),
        ("2026-02-31", "invalid_trial_date"),
        ("2026-12-19", "outside_trial_schedule"),
        ("2026-12-21", "outside_trial_schedule"),
    ],
)
def test_trial_entrypoint_rejects_wrong_date_before_db(
    monkeypatch, capsys, trial, expected
):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 20, 9, 0, tzinfo=tz)

    monkeypatch.setattr(vk_daily, "datetime", Clock)
    monkeypatch.setattr(vk_daily, "setup_logging", lambda **_: None)
    monkeypatch.setattr(
        vk_daily, "create_async_engine", lambda *a, **k: pytest.fail("DB attempted")
    )
    monkeypatch.setattr(
        vk_daily, "get_settings", lambda: SimpleNamespace(CATRULER_DAILY_ENABLED=True)
    )
    monkeypatch.setattr(
        sys, "argv", ["vk_daily", "--owner-confirmed-workers-free", trial]
    )
    assert vk_daily.main() == 1
    assert expected in capsys.readouterr().out


def test_trial_deadline_is_anchored_to_slot_and_pending_slots_denied(monkeypatch):
    class Clock(datetime):
        minute = 4
        second = 59

        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 20, 9, cls.minute, cls.second, tzinfo=tz)

    class Engine:
        async def dispose(self):
            pass

    class Session:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

    owner, channel = uuid4(), uuid4()
    local_settings = Settings(
        _env_file=None,
        ENCRYPTION_KEY=Fernet.generate_key().decode(),
        CATRULER_DAILY_ENABLED=True,
        CATRULER_DAILY_OWNER_ID=str(owner),
        CATRULER_DAILY_CHANNEL_ID=str(channel),
        CATRULER_DAILY_GROUP_ID="42",
        CATRULER_DAILY_TEXT_MODEL="cf_glm_flash",
        CATRULER_DAILY_IMAGE_MODEL="cf_flux_klein",
        CATRULER_DAILY_STATE_DIR="/tmp/fixture",
        CLOUDFLARE_API_TOKEN="fixture",
        CLOUDFLARE_ACCOUNT_ID=ACCOUNT,
    )
    monkeypatch.setattr(vk_daily, "datetime", Clock)
    monkeypatch.setattr(vk_daily, "create_async_engine", lambda *a, **k: Engine())
    monkeypatch.setattr(vk_daily, "async_sessionmaker", lambda *a, **k: Session)
    monkeypatch.setattr(
        vk_daily,
        "ProviderAccountBillingRepository",
        lambda _: SimpleNamespace(get=AsyncMock(return_value=evidence())),
    )
    target = SimpleNamespace(
        user_id=owner,
        is_active=True,
        platform=vk_daily.PlatformEnum.vk,
        vk_config=SimpleNamespace(group_id="42", community_token="test"),
    )
    monkeypatch.setattr(
        vk_daily.channel_repo, "get_by_id", AsyncMock(return_value=target)
    )
    monkeypatch.setattr(vk_daily, "load_grant", lambda *a, **k: "synthetic")
    monkeypatch.setattr(vk_daily, "ensure_enabled", AsyncMock())
    ranked = AsyncMock(side_effect=AssertionError("ran ranked policy"))
    monkeypatch.setattr(vk_daily, "get_model_priorities", ranked)

    async def publish(*args, deadline, ranked_chains, publication_admission, **kwargs):
        assert 539 < deadline - asyncio.get_running_loop().time() <= 541
        assert ranked_chains is None
        assert (await publication_admission()).allowed
        return {"status": "in_fixture"}

    monkeypatch.setattr(vk_daily, "publish_slot", publish)
    assert asyncio.run(
        vk_daily._run(
            "20261220-12", local_settings, workers_free_trial_date="2026-12-20"
        )
    ) == {"status": "in_fixture"}
    Clock.minute = 5
    assert asyncio.run(
        vk_daily._run(
            "20261220-12", local_settings, workers_free_trial_date="2026-12-20"
        )
    ) == {"status": "outside_trial_schedule"}
    ranked.assert_not_awaited()


def test_manual_policy_binds_exact_route_body_url_and_credential():
    instance = generator(AsyncMock(return_value=evidence()))
    policy = instance._daily_workers_free_policy
    config = instance.selected_models()[0][2]
    endpoint = (
        f"https://api.cloudflare.com/client/v4/accounts/{ACCOUNT}/ai/run/{config.model}"
    )

    def request(method="POST", url=endpoint, token="fixture"):
        return httpx.Request(method, url, headers={"Authorization": f"Bearer {token}"})

    assert policy.matches_request(config, request())
    assert not policy.matches_request(config, request(method="GET"))
    assert not policy.matches_request(config, request(url=endpoint + "?fallback=paid"))
    assert not policy.matches_request(
        config, request(url=endpoint.replace(ACCOUNT, "b" * 32))
    )
    assert not policy.matches_request(config, request(token="another"))
    config.extra = {"fallback": "paid"}
    assert not policy.matches_request(config, request())
