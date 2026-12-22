"""T03: real CLI/main + migrated disposable PostgreSQL + provider spies + VK.

Run only against a newly started, empty PostgreSQL container (never an existing
database): T03_DISPOSABLE_POSTGRES=1 TEST_DATABASE_URL=... pytest <this file>.
The shared fixtures migrate/create/drop a unique database for every case.
Cron's process/argv/umask boundary is covered separately by
offline_tests/test_catruler_cron.py; this test invokes main() in-process so the
clock, policy snapshots and inference handlers can be deterministic spies.
An available policy snapshot is synthetic, not evidence of live free budget.
"""

import asyncio
import json
import logging
import os
import socket
import sys
import time
from contextlib import ExitStack, contextmanager
from datetime import UTC, datetime
from urllib.parse import parse_qs
from uuid import uuid4

import httpx
import pytest
import pytest_asyncio
import structlog
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core import settings as settings_module
from app.core.db.models.models import Channel, PlatformEnum, User, VKChannelConfig
from app.core.services.generation.free_only import FreeOnlyGuard, FreeStatus
from app.core.services.generation.post_generator import PostGenerator, ProviderError
from app.core.services.posters import vk_logging
from app.core.services.posters.vk_auth import write_grant
from app.services.catruler_daily import cat_prompt, slot_guid
from app.services.model_availability_service import set_global_override
from tests.environment import configure_test_settings
from tools import vk_daily

pytestmark = pytest.mark.skipif(
    os.environ.get("T03_DISPOSABLE_POSTGRES") != "1",
    reason="T03 requires an explicitly supplied newly started disposable PostgreSQL",
)

SLOT = "20261217-12"
PHOTO_TOKEN = "synthetic-photo-token-t03"
COMMUNITY_TOKEN = "synthetic-community-token-t03"
CAPTION = "Четыре кота в одном посте"
IMAGES = tuple(b"\x89PNG\r\n\x1a\n" + bytes([i]) for i in range(4))


@pytest_asyncio.fixture
async def daily(db_engine, tmp_path, monkeypatch):
    configure_test_settings()
    owner, channel = uuid4(), uuid4()
    maker = async_sessionmaker(db_engine, expire_on_commit=False)
    async with maker() as db:
        db.add(User(id=owner, telegram_id=30003))
        await db.flush()
        db.add(
            Channel(
                id=channel,
                user_id=owner,
                platform=PlatformEnum.vk,
                name="Synthetic T03 channel",
                vk_config=VKChannelConfig(
                    group_id="123", _community_token=COMMUNITY_TOKEN
                ),
            )
        )
        await db.commit()
        for kind, key in (("text", "or_gemini"), ("image", "pollen_flux")):
            await set_global_override(
                db, kind=kind, model_key=key, enabled=True, reason=None
            )

    state = tmp_path / "state"
    grant = tmp_path / "synthetic-vk-grant"
    settings = settings_module.get_settings().model_copy(
        update={
            "DATABASE_URL": db_engine.url.render_as_string(hide_password=False),
            "CATRULER_DAILY_ENABLED": True,
            "CATRULER_DAILY_OWNER_ID": str(owner),
            "CATRULER_DAILY_CHANNEL_ID": str(channel),
            "CATRULER_DAILY_GROUP_ID": "123",
            "CATRULER_DAILY_IMAGE_MODEL": "pollen_flux",
            "CATRULER_DAILY_TEXT_MODEL": "or_gemini",
            "CATRULER_DAILY_STATE_DIR": str(state),
            "VK_PHOTO_AUTH_FILE": str(grant),
        }
    )
    monkeypatch.setattr(settings_module, "_settings", settings)
    write_grant(grant, channel, "123", PHOTO_TOKEN, int(time.time()) + 3600)

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            assert tz is UTC
            return datetime(2026, 12, 17, 9, 0, tzinfo=UTC)

    monkeypatch.setattr(vk_daily, "datetime", Clock)

    monkeypatch.setattr(sys, "argv", ["tools.vk_daily"])

    # Fail closed for every socket except this fixture's disposable database.
    original_connect = socket.socket.connect
    original_connect_ex = socket.socket.connect_ex
    target = make_url(settings.database_url)

    def checked_connect(sock, address):
        assert address[:2] == (target.host, target.port), "Unexpected network target"
        return original_connect(sock, address)

    def checked_connect_ex(sock, address):
        assert address[:2] == (target.host, target.port), "Unexpected network target"
        return original_connect_ex(sock, address)

    monkeypatch.setattr(socket.socket, "connect", checked_connect)
    monkeypatch.setattr(socket.socket, "connect_ex", checked_connect_ex)
    events, requests = [], []
    scenario = {
        "quota": True,
        "save_failure": False,
        "image_failure": False,
        "ambiguous": False,
    }

    async def quota(guard, config, client):
        events.append(("quota", config.provider))
        return FreeStatus(
            "available" if scenario["quota"] else "exhausted", "synthetic_snapshot"
        )

    async def image(generator, prompt, config, client):
        index = sum(kind == "image" for kind, _ in events)
        events.append(("image", prompt))
        if scenario["image_failure"] and index == 2:
            raise ProviderError("pollen", "synthetic_third_image_failure")
        return IMAGES[index]

    async def text(generator, prompt, config, client):
        assert prompt == cat_prompt(SLOT)
        events.append(("caption", prompt))
        return CAPTION

    monkeypatch.setattr(FreeOnlyGuard, "check", quota)
    monkeypatch.setattr(PostGenerator, "_generate_pollen_image", image)
    monkeypatch.setattr(PostGenerator, "_generate_openai_compat", text)
    saved = 0

    def send(request):
        nonlocal saved
        assert request.method == "POST"
        assert request.url.scheme == "https"
        path = request.url.path
        requests.append(path)
        if path == "/upload":
            assert request.url.host == "pu.vk.com"
            assert IMAGES[saved] in request.content
            assert PHOTO_TOKEN.encode() not in request.content
            assert COMMUNITY_TOKEN.encode() not in request.content
            return httpx.Response(200, json={"photo": "blob", "server": 1, "hash": "h"})
        assert request.url.host == "api.vk.com"
        data = parse_qs(request.content.decode())
        if path.endswith("photos.getWallUploadServer"):
            assert data["access_token"] == [PHOTO_TOKEN]
            assert data["group_id"] == ["123"]
            return httpx.Response(
                200, json={"response": {"upload_url": "https://pu.vk.com/upload"}}
            )
        if path.endswith("photos.saveWallPhoto"):
            assert data["access_token"] == [PHOTO_TOKEN]
            saved += 1
            if scenario["save_failure"] and saved == 3:
                return httpx.Response(200, json={"error": {"error_code": 15}})
            return httpx.Response(
                200, json={"response": [{"owner_id": 42, "id": saved}]}
            )
        assert path == "/method/wall.post"
        assert saved == 4
        assert data["access_token"] == [COMMUNITY_TOKEN]
        assert data["owner_id"] == ["-123"] and data["from_group"] == ["1"]
        assert data["message"] == [CAPTION]
        assert data["attachments"] == ["photo42_1,photo42_2,photo42_3,photo42_4"]
        assert data["guid"] == [slot_guid(channel, SLOT)]
        return httpx.Response(
            200,
            json={"response": {} if scenario["ambiguous"] else {"post_id": 99}},
        )

    original_client = httpx.AsyncClient
    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kw: original_client(transport=httpx.MockTransport(send), **kw),
    )
    return channel, grant, state, events, requests, scenario, maker


def _restore_root_handlers(root, prior):
    prior_ids = {id(handler) for handler in prior}
    added = {
        id(handler): handler
        for handler in root.handlers
        if id(handler) not in prior_ids
    }
    root.handlers[:] = prior
    # ExitStack closes all new handlers even if one of them raises.
    with ExitStack() as cleanup:
        for handler in added.values():
            cleanup.callback(handler.close)


@contextmanager
def _fixture_cli_logging():
    original = vk_daily.setup_logging
    configured = structlog.is_configured()
    prior = dict(structlog.get_config())
    root = logging.getLogger()
    clients = tuple(logging.getLogger(name) for name in ("httpx", "httpcore"))

    def setup_fixture_logging(*, stream, json_output):
        assert stream is sys.stderr
        assert json_output is True
        return original(stream=stream, json_output=json_output)

    with ExitStack() as cleanup:
        if configured:
            cleanup.callback(structlog.configure, **prior)
        else:
            cleanup.callback(structlog.reset_defaults)
        cleanup.callback(root.setLevel, root.level)
        for logger in clients:
            cleanup.callback(logger.setLevel, logger.level)
        cleanup.callback(_restore_root_handlers, root, tuple(root.handlers))
        patch = cleanup.enter_context(pytest.MonkeyPatch.context())
        patch.setattr(vk_daily, "setup_logging", setup_fixture_logging)
        # A previously bound proxy can retain the old stdout logger.
        patch.setattr(vk_logging, "logger", structlog.get_logger(vk_logging.__name__))
        yield


def invoke(capsys, status, code):
    with _fixture_cli_logging():
        assert vk_daily.main() == code
        captured = capsys.readouterr()
        result = json.loads(captured.out)
        assert result["status"] == status
        return result


@pytest.mark.parametrize("outcome", ["published", "third_photo", "ambiguous"])
def test_first_slot_and_rerun(daily, capsys, outcome):
    channel, _, state, events, requests, scenario, _ = daily
    scenario["save_failure"] = outcome == "third_photo"
    scenario["ambiguous"] = outcome == "ambiguous"
    status = {
        "published": "published",
        "third_photo": "publication_failed",
        "ambiguous": "publication_outcome_unknown",
    }[outcome]
    result = invoke(capsys, status, int(outcome != "published"))
    if outcome == "published":
        assert result["post_id"] == "99"
        assert result["post_url"] == "https://vk.com/wall-123_99"
    assert events[:2] == [("quota", "open_router"), ("quota", "pollen")]
    assert [value for kind, value in events if kind == "image"] == [
        cat_prompt(SLOT)
    ] * 4
    assert [kind for kind, _ in events if kind != "quota"] == [
        "caption",
        "image",
        "image",
        "image",
        "image",
    ]
    count = 3 if outcome == "third_photo" else 4
    assert requests == [
        "/method/photos.getWallUploadServer",
        "/upload",
        "/method/photos.saveWallPhoto",
    ] * count + ([] if outcome == "third_photo" else ["/method/wall.post"])
    assert [p.name for p in state.iterdir()] == [f"{slot_guid(channel, SLOT)}.claimed"]
    before = events.copy(), requests.copy()
    invoke(capsys, "slot_already_claimed", 0)
    assert (events, requests) == before


@pytest.mark.parametrize(
    "invalid", ["wrong_channel", "wrong_group", "expired", "too_short"]
)
def test_invalid_grant_stops_before_quota_or_inference(daily, capsys, invalid):
    channel, grant, state, events, requests, _, _ = daily
    write_grant(
        grant,
        uuid4() if invalid == "wrong_channel" else channel,
        "456" if invalid == "wrong_group" else "123",
        PHOTO_TOKEN,
        int(time.time()) + {"expired": -1, "too_short": 899}.get(invalid, 3600),
    )
    invoke(capsys, "vk_authorization_required", 1)
    assert not events and not requests and not state.exists()


def test_disallowed_quota_stops_before_inference_and_rerun_is_safe(daily, capsys):
    _, _, _, events, requests, scenario, _ = daily
    scenario["quota"] = False
    result = invoke(capsys, "pipeline_failed", 1)
    assert result["reason"] == "FreeOnlyDenied"
    assert events == [("quota", "open_router"), ("quota", "pollen")]
    assert not requests
    before = events.copy()
    invoke(capsys, "slot_already_claimed", 0)
    assert events == before and not requests


def test_third_image_failure_stops_before_vk_and_does_not_repeat_caption(daily, capsys):
    _, _, _, events, requests, scenario, _ = daily
    scenario["image_failure"] = True
    result = invoke(capsys, "pipeline_failed", 1)
    assert result["reason"] == "ProviderError"
    assert [value for kind, value in events if kind == "image"] == [
        cat_prompt(SLOT)
    ] * 3
    assert [kind for kind, _ in events if kind != "quota"] == [
        "caption",
        "image",
        "image",
        "image",
    ]
    assert not requests
    before = events.copy()
    invoke(capsys, "slot_already_claimed", 0)
    assert events == before and not requests


def test_database_disabled_model_stops_before_quota(daily, capsys):
    _, _, state, events, requests, _, maker = daily

    async def disable():
        async with maker() as db:
            await set_global_override(
                db,
                kind="image",
                model_key="pollen_flux",
                enabled=False,
                reason="maintenance",
            )

    asyncio.run(disable())
    result = invoke(capsys, "pipeline_failed", 1)
    assert result["reason"] == "HTTPException"
    assert not events and not requests and not state.exists()
