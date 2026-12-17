import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from unittest.mock import Mock
from urllib.parse import parse_qs
from uuid import uuid4

import httpx
import pytest

from app.core.services.posters import poster
from app.services import catruler_daily as daily
from app.services.catruler_daily import (
    cat_prompt,
    claim_slot,
    moscow_slot,
    publish_slot,
    slot_guid,
    slot_image_seeds,
)
from tests.environment import configure_test_settings

SLOT = "20261217-12"
TOK = "photo-credential"
GROUP = "group-credential"
PNG = b"\x89PNG\r\n\x1a\n"


@pytest.fixture(autouse=True)
def settings():
    configure_test_settings()


@pytest.mark.parametrize(
    "hour,minute,local",
    [(9, 0, "12"), (13, 4, "16"), (17, 0, "20"), (13, 5, None), (11, 0, None)],
)
def test_moscow_schedule(hour, minute, local):
    instant = datetime(2026, 12, 17, hour, minute, tzinfo=UTC)
    assert moscow_slot(instant) == (f"20261217-{local}" if local else None)


def test_one_reproducible_shared_prompt_with_role_and_style():
    prompt = cat_prompt(SLOT)
    assert isinstance(prompt, str) and prompt == cat_prompt(SLOT)
    assert "кот" in prompt and "короткую подпись на русском" in prompt


def test_slot_claim_is_atomic(tmp_path):
    guid = slot_guid(uuid4(), SLOT)
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda _: claim_slot(tmp_path, guid), range(12)))
    assert results.count(True) == 1
    assert claim_slot(tmp_path, guid) is False


class FakeGenerator:
    def __init__(self, *, repeat=False, seeded=False):
        self.events = []
        self.repeat = repeat
        self.supports_image_seed = seeded
        self.seeds = []

    async def preflight_pair(self):
        self.events.append("quota")

    async def generate_image(self, prompt, *, seed=None):
        self.events.append(("image", prompt))
        self.seeds.append(seed)
        return PNG + (b"same" if self.repeat else bytes([len(self.events)])), "mock"

    async def generate_text(self, prompt):
        self.events.append(("caption", prompt))
        return "Тестовая подпись", "mock"


def test_full_slot_only_publishes_one_gallery_and_never_repeats(tmp_path, monkeypatch):
    core = FakeGenerator(seeded=True)
    build_prompt = Mock(wraps=cat_prompt)
    monkeypatch.setattr(daily, "cat_prompt", build_prompt)
    target = poster.Platform("vk", "123", GROUP, TOK)
    channel = uuid4()
    posted = []

    class Adapter:
        def __init__(self, platform):
            assert platform is target

        async def publish_gallery(self, caption, images, *, guid):
            posted.append((caption, len(images), guid))
            return poster.PublishResult("vk", "123", True, post_id="99")

    first = asyncio.run(
        publish_slot(SLOT, channel, tmp_path, core, target, adapter_factory=Adapter)
    )
    second = asyncio.run(
        publish_slot(SLOT, channel, tmp_path, core, target, adapter_factory=Adapter)
    )
    assert first["status"] == "published"
    assert second["status"] == "slot_already_claimed"
    assert core.events == [
        "quota",
        ("caption", cat_prompt(SLOT)),
        *[("image", cat_prompt(SLOT))] * 4,
    ]
    assert posted == [("Тестовая подпись", 4, slot_guid(channel, SLOT))]
    build_prompt.assert_called_once_with(SLOT)
    assert tuple(core.seeds) == slot_image_seeds(SLOT)
    assert len(set(core.seeds)) == 4


def test_missing_token_and_duplicate_images_never_publish(tmp_path):
    def forbidden(*args):
        pytest.fail("must not attempt publication")

    gen = FakeGenerator(repeat=True)
    no_token = poster.Platform("vk", "123", GROUP)
    res = asyncio.run(
        publish_slot(SLOT, uuid4(), tmp_path, gen, no_token, adapter_factory=forbidden)
    )
    assert res["status"] == "vk_authorization_required"
    assert gen.events == []
    target = poster.Platform("vk", "123", GROUP, TOK)
    res = asyncio.run(
        publish_slot(SLOT, uuid4(), tmp_path, gen, target, adapter_factory=forbidden)
    )
    assert res["status"] == "invalid_or_duplicate_photo"
    assert gen.events == [
        "quota",
        ("caption", cat_prompt(SLOT)),
        *[("image", cat_prompt(SLOT))] * 2,
    ]


@pytest.mark.parametrize(
    "failure,status",
    [("empty", "invalid_caption"), ("timeout", "generation_deadline_reached")],
)
def test_legacy_caption_failure_does_not_generate_images_or_publish(
    tmp_path, failure, status
):
    class CaptionFailure(FakeGenerator):
        async def generate_text(self, prompt):
            self.events.append("caption")
            if failure == "timeout":
                raise TimeoutError
            return "   ", "mock"

        async def generate_image(self, prompt):
            pytest.fail("image generation must not start")

    def forbidden(*args):
        pytest.fail("publication must not start")

    gen = CaptionFailure()
    channel = uuid4()
    target = poster.Platform("vk", "123", GROUP, TOK)
    result = asyncio.run(
        publish_slot(SLOT, channel, tmp_path, gen, target, adapter_factory=forbidden)
    )
    assert result == {"status": status}
    assert gen.events == ["quota", "caption"]
    assert asyncio.run(
        publish_slot(SLOT, channel, tmp_path, gen, target, adapter_factory=forbidden)
    ) == {"status": "slot_already_claimed"}


@pytest.mark.parametrize("fail_at", [None, 3])
def test_gallery_uploads_four_then_posts_once(monkeypatch, fail_at):
    calls = []
    saved = 0

    def send(request):
        nonlocal saved
        path = request.url.path
        calls.append(path)
        if path == "/upload":
            assert request.url.host == "pu.vk.com"
            assert TOK.encode() not in request.content
            return httpx.Response(
                200, json={"photo": "blob", "server": 1, "hash": "hash"}
            )
        data = parse_qs(request.content.decode())
        if path.endswith("photos.getWallUploadServer"):
            assert data["access_token"] == [TOK]
            return httpx.Response(
                200, json={"response": {"upload_url": "https://pu.vk.com/upload"}}
            )
        if path.endswith("photos.saveWallPhoto"):
            assert data["access_token"] == [TOK]
            saved += 1
            if saved == fail_at:
                return httpx.Response(200, json={"error": {"error_code": 15}})
            return httpx.Response(
                200, json={"response": [{"owner_id": 42, "id": saved}]}
            )
        assert data["access_token"] == [GROUP]
        assert data["attachments"] == ["photo42_1,photo42_2,photo42_3,photo42_4"]
        assert data["guid"] == ["a" * 32]
        return httpx.Response(200, json={"response": {"post_id": 99}})

    original = httpx.AsyncClient
    monkeypatch.setattr(
        poster.httpx,
        "AsyncClient",
        lambda **kw: original(transport=httpx.MockTransport(send), **kw),
    )
    target = poster.VKAdapter(poster.Platform("vk", "123", GROUP, TOK))
    images = tuple(PNG + bytes([i]) for i in range(4))
    result = asyncio.run(target.publish_gallery("caption", images, guid="a" * 32))
    assert result.success == (fail_at is None)
    assert calls.count("/method/wall.post") == int(fail_at is None)
    assert saved == (fail_at or 4)
