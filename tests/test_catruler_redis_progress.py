import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import parse_qs
from uuid import uuid4

import httpx
import pytest
from cryptography.fernet import Fernet

from app.core.services.posters.poster import Platform, VKAdapter
from app.services.catruler_progress import TTL, GalleryProgress, progress_lock
from tools import vk_gallery_once


class FakeRedis:
    def __init__(self):
        self.data = {}
        self.failure = False

    async def get(self, name):
        if self.failure:
            raise ConnectionError
        return self.data.get(name)

    async def set(self, name, value, *, ex):
        assert ex == TTL
        self.data[name] = value

    async def aclose(self):
        pass


@pytest.fixture
def runner(monkeypatch, tmp_path):
    redis = FakeRedis()
    monkeypatch.setenv("ENCRYPTION_KEY", Fernet.generate_key().decode())
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    monkeypatch.setattr(VKAdapter, "_timeout", lambda self: httpx.Timeout(5))
    monkeypatch.setattr(
        GalleryProgress,
        "connect",
        classmethod(
            lambda cls, _url, channel, group, guid: cls(redis, channel, group, guid)
        ),
    )
    settings = SimpleNamespace(REDIS_URL="redis://isolated")
    owner, channel = uuid4(), uuid4()
    platform = Platform("vk", "1", "key-not-for-redis", "photo-not-for-redis")
    state = Path(tmp_path) / "state"
    guid = "f" * 32
    images = tuple(b"\xff\xd8\xff" + bytes([65 + i]) * 12 for i in range(4))

    def invoke():
        return asyncio.run(
            vk_gallery_once.send_resumable(
                settings,
                owner,
                channel,
                "1",
                "caption",
                state,
                guid,
                images,
                platform,
            )
        )

    return redis, state, guid, invoke


def network(
    monkeypatch,
    *,
    fail_upload=None,
    fail_save=None,
    reject_save=None,
    wall_timeout=False,
):
    actual_client = httpx.AsyncClient
    calls = {"upload": [], "save": [], "wall": 0}
    upload_no = 0

    def serve(request):
        nonlocal upload_no
        method = request.url.path.rsplit("/", 1)[-1]
        if method == "photos.getWallUploadServer":
            upload_no += 1
            url = f"https://upload.vk.com/photo/{upload_no}?do_not_cache=signed"
            return httpx.Response(200, json={"response": {"upload_url": url}})
        if request.url.host == "upload.vk.com":
            frame = next(i for i in range(4) if bytes([65 + i]) * 12 in request.content)
            calls["upload"].append(frame)
            if frame == fail_upload and calls["upload"].count(frame) == 1:
                return httpx.Response(405, text="gateway error")
            return httpx.Response(
                200, json={"photo": str(frame), "server": 1, "hash": "h"}
            )
        if method == "photos.saveWallPhoto":
            frame = int(parse_qs(request.content.decode())["photo"][0])
            calls["save"].append(frame)
            if frame == fail_save:
                raise httpx.ReadTimeout("status unavailable")
            if frame == reject_save:
                return httpx.Response(200, json={"error": {"error_code": 100}})
            return httpx.Response(
                200,
                json={
                    "response": [
                        {
                            "owner_id": -1,
                            "id": frame + 1,
                            "access_key": "private_access",
                        }
                    ]
                },
            )
        assert method == "wall.post"
        calls["wall"] += 1
        if wall_timeout:
            raise httpx.ReadTimeout("status unavailable")
        return httpx.Response(200, json={"response": {"post_id": 42}})

    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kw: actual_client(transport=httpx.MockTransport(serve), **kw),
    )
    return calls


def test_resume_missing_frame_and_never_repeat_wall(runner, monkeypatch):
    redis, state, guid, invoke = runner
    calls = network(monkeypatch, fail_upload=1)
    assert invoke() == {
        "status": "gallery_pending",
        "pending_frames": [2],
        "blocked_frames": [],
    }
    assert calls["save"] == [0, 2, 3]
    assert not (state / f"{guid}.claimed").exists()
    assert invoke()["post_url"] == "https://vk.com/wall-1_42"
    assert (state / f"{guid}.receipt.json").is_file()
    assert calls == {"upload": [0, 1, 2, 3, 1], "save": [0, 2, 3, 1], "wall": 1}
    values = b"".join(redis.data.values())
    assert b"https://vk.com/wall-1_42" in values
    for secret in (
        b"signed",
        b"private_access",
        b"key-not-for-redis",
        b"photo-not-for-redis",
    ):
        assert secret not in values
    redis.data.clear()
    replay = invoke()
    assert replay["status"] == "gallery_already_claimed"
    assert replay["post_url"] == "https://vk.com/wall-1_42"
    assert any(value == b"https://vk.com/wall-1_42" for value in redis.data.values())
    assert calls["wall"] == 1


def test_ambiguous_save_is_never_replayed(runner, monkeypatch):
    _, _, _, invoke = runner
    calls = network(monkeypatch, fail_save=1)
    assert invoke()["blocked_frames"] == [2]
    assert invoke()["blocked_frames"] == [2]
    assert calls == {"upload": [0, 1, 2, 3], "save": [0, 1, 2, 3], "wall": 0}


def test_redis_expiry_and_outage_do_not_restart_media(runner, monkeypatch):
    redis, _, _, invoke = runner
    calls = network(monkeypatch, fail_upload=1)
    assert invoke()["pending_frames"] == [2]
    redis.failure = True
    assert invoke()["status"] == "gallery_progress_unavailable"
    redis.failure = False
    redis.data.clear()
    assert invoke()["status"] == "gallery_progress_lost"
    assert calls == {"upload": [0, 1, 2, 3], "save": [0, 2, 3], "wall": 0}


def test_wall_timeout_remains_terminal_when_cache_is_gone(runner, monkeypatch):
    redis, _, _, invoke = runner
    calls = network(monkeypatch, wall_timeout=True)
    assert invoke()["status"] == "publication_outcome_unknown"
    redis.data.clear()
    assert invoke()["status"] == "gallery_already_claimed"
    assert calls["wall"] == 1


def test_concurrent_runner_must_not_enter(runner):
    _, state, guid, invoke = runner
    with progress_lock(state, guid) as acquired:
        assert acquired
        assert invoke()["status"] == "gallery_busy"


def test_explicit_vk_save_rejection_reports_code_without_retry(runner, monkeypatch):
    _, _, _, invoke = runner
    calls = network(monkeypatch, reject_save=1)
    assert invoke()["save_errors"] == {2: 100}
    assert invoke()["save_errors"] == {2: 100}
    assert calls == {"upload": [0, 1, 2, 3], "save": [0, 1, 2, 3], "wall": 0}


def test_daily_resumes_generation_without_regenerating_existing_frames(
    runner, monkeypatch
):
    from app.services.catruler_daily import publish_slot, slot_image_seeds

    redis, state, _, _ = runner
    calls = network(monkeypatch)
    owner, channel = uuid4(), uuid4()
    platform = Platform("vk", "1", "key-not-for-redis", "photo-not-for-redis")
    slot = "20261219-12"
    seeds = slot_image_seeds(slot)
    generated = []

    async def generate_image(_prompt, *, seed):
        index = seeds.index(seed)
        generated.append(index)
        return b"\xff\xd8\xff" + bytes([65 + index]) * 12, None

    text = AsyncMock(return_value=("caption", None))
    generator = SimpleNamespace(
        supports_image_seed=True,
        preflight_pair=AsyncMock(),
        generate_image=generate_image,
        generate_text=text,
    )

    def invoke():
        return asyncio.run(
            publish_slot(
                slot,
                channel,
                state,
                generator,
                platform,
                progress_redis_url="redis://isolated",
                owner=owner,
                progress_profile="test",
            )
        )

    original_claim = GalleryProgress.claim_generation
    first = True

    def stop_before_claim(self, name):
        nonlocal first
        if first and name == "single:image:1":
            first = False
            raise TimeoutError
        return original_claim(self, name)

    monkeypatch.setattr(GalleryProgress, "claim_generation", stop_before_claim)
    assert invoke() == {
        "status": "gallery_progress_unavailable",
        "reason": "TimeoutError",
    }
    assert calls == {"upload": [], "save": [], "wall": 0}
    assert invoke()["status"] == "published"
    assert generated == [0, 1, 2, 3]
    assert text.await_count == 1
    assert calls["wall"] == 1
    redis.data.clear()
    assert invoke()["post_url"] == "https://vk.com/wall-1_42"
    assert calls["wall"] == 1


def test_daily_generation_timeout_and_individual_key_loss_cannot_spend_twice(
    runner, monkeypatch
):
    from app.services.catruler_daily import publish_slot, slot_image_seeds

    redis, state, _, _ = runner
    calls = network(monkeypatch)
    owner, channel = uuid4(), uuid4()
    platform = Platform("vk", "1", "key-not-for-redis", "photo-not-for-redis")
    slot = "20261219-12"
    seeds = slot_image_seeds(slot)
    generated = []

    async def generate_image(_prompt, *, seed):
        index = seeds.index(seed)
        generated.append(index)
        if index == 1:
            raise TimeoutError
        return b"\xff\xd8\xff" + bytes([65 + index]) * 12, None

    text = AsyncMock(return_value=("caption", None))
    generator = SimpleNamespace(
        supports_image_seed=True,
        preflight_pair=AsyncMock(),
        generate_image=generate_image,
        generate_text=text,
    )

    def invoke():
        return asyncio.run(
            publish_slot(
                slot,
                channel,
                state,
                generator,
                platform,
                progress_redis_url="redis://isolated",
                owner=owner,
                progress_profile="test",
            )
        )

    assert invoke()["reason"] == "TimeoutError"
    assert invoke() == {
        "status": "generation_result_unresolved",
        "kind": "image",
        "frame": 2,
    }
    for key in list(redis.data):
        if key.endswith(":image:0"):
            del redis.data[key]
    assert invoke() == {
        "status": "generation_result_unresolved",
        "kind": "image",
        "frame": 1,
    }
    assert text.await_count == 1
    assert generated == [0, 1]
    assert calls["wall"] == 0


@pytest.mark.parametrize("kind", ["caption", "image"])
def test_ranked_later_denial_is_not_proof_an_earlier_dispatch_failed(
    runner, monkeypatch, kind
):
    from app.services.catruler_daily import (
        LocalModelDisabledError,
        RankedCandidate,
        publish_slot,
    )

    _, state, _, _ = runner
    calls = network(monkeypatch)
    owner, channel = uuid4(), uuid4()
    platform = Platform("vk", "1", "key-not-for-redis", "photo-not-for-redis")
    admitted = []

    async def admit(route_kind, candidate):
        admitted.append((route_kind, candidate))
        if deny_a and candidate == "a":
            raise LocalModelDisabledError

    allowed = SimpleNamespace(allowed=True)
    model_a = SimpleNamespace(
        provider_status=AsyncMock(return_value=allowed),
        generate_text=AsyncMock(
            side_effect=TimeoutError if kind == "caption" else None,
            return_value=("caption", None),
        ),
        generate_image=AsyncMock(side_effect=TimeoutError),
    )
    model_b = SimpleNamespace(
        provider_status=AsyncMock(return_value=allowed),
        generate_text=AsyncMock(),
        generate_image=AsyncMock(),
    )
    ranks = {
        route: tuple(
            RankedCandidate(key, model, key)
            for key, model in (("a", model_a), ("b", model_b))
        )
        for route in ("image", "text")
    }

    def invoke():
        return asyncio.run(
            publish_slot(
                "20261219-12",
                channel,
                state,
                model_a,
                platform,
                ranked_chains=ranks,
                admit=admit,
                progress_redis_url="redis://isolated",
                owner=owner,
                progress_profile="test",
            )
        )

    deny_a = False
    assert invoke()["reason"] == "TimeoutError"
    admissions_before = list(admitted)
    deny_a = True
    assert invoke() == {
        "status": "generation_result_unresolved",
        "kind": kind,
        "frame": 1 if kind == "image" else None,
    }
    assert admitted == admissions_before
    model_b.provider_status.assert_not_awaited()
    model_b.generate_text.assert_not_awaited()
    model_b.generate_image.assert_not_awaited()
    assert calls["wall"] == 0
