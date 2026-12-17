import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from offline_tests.test_functional import png_bytes
from tools import vk_gallery_once as gallery


def case(tmp_path):
    owner, channel = uuid4(), uuid4()
    png = png_bytes()
    # Add a distinct valid PNG ancillary chunk before IEND.
    import struct
    import zlib

    paths = []
    for index in range(4):
        chunk = b"tEXt" + b"Fixture\x00" + bytes([65 + index])
        path = tmp_path / f"{index}.png"
        path.write_bytes(
            png[:-12]
            + struct.pack(">I", len(chunk) - 4)
            + chunk
            + struct.pack(">I", zlib.crc32(chunk))
            + png[-12:]
        )
        paths.append(path)
    argv = [
        "--owner",
        str(owner),
        "--channel",
        str(channel),
        "--group",
        "123",
        "--caption",
        "Коты",
    ]
    for path in paths:
        argv.extend(("--image", str(path)))
    return owner, channel, paths, argv


def test_preview_is_offline_and_requires_exact_approval(tmp_path, monkeypatch, capsys):
    _, _, paths, argv = case(tmp_path)
    monkeypatch.setattr(
        gallery, "get_settings", lambda: pytest.fail("settings before approval")
    )
    state = tmp_path / "new"
    assert gallery.main(argv + ["--state-dir", str(state)]) == 0
    assert json.loads(capsys.readouterr().out)["target_verified"] is False
    assert (
        gallery.main(argv + ["--approve-gallery", "wrong", "--state-dir", str(state)])
        == 2
    )
    assert not state.exists()
    paths[-1].write_bytes(paths[0].read_bytes())
    assert gallery.main(argv) == 2


@pytest.mark.asyncio
async def test_missing_grant_then_unknown_outcome_never_retries(tmp_path, monkeypatch):
    owner, channel, paths, _ = case(tmp_path)
    guid, images = gallery.prepare(owner, channel, "123", "Коты", paths)
    state = tmp_path / "operator"
    settings = SimpleNamespace(
        CATRULER_DAILY_OWNER_ID=str(owner),
        CATRULER_DAILY_CHANNEL_ID=str(channel),
        CATRULER_DAILY_GROUP_ID="123",
        CATRULER_DAILY_STATE_DIR=str(tmp_path / "cron"),
        CATRULER_GALLERY_STATE_DIR=str(state),
    )
    monkeypatch.setattr(gallery, "get_settings", lambda: settings)
    auth = AsyncMock(side_effect=[None, object()])
    monkeypatch.setattr(gallery, "authorize", auth)
    publish = AsyncMock(side_effect=TimeoutError)
    monkeypatch.setattr(
        gallery, "VKAdapter", lambda _: SimpleNamespace(publish_gallery=publish)
    )
    assert (await gallery.send(owner, channel, "123", "Коты", state, guid, images))[
        "status"
    ] == "vk_authorization_required"
    assert not state.exists()
    assert (await gallery.send(owner, channel, "123", "Коты", state, guid, images))[
        "status"
    ] == "publication_outcome_unknown"
    assert (await gallery.send(owner, channel, "123", "Коты", state, guid, images))[
        "status"
    ] == "gallery_already_claimed"
    publish.assert_awaited_once_with("Коты", images, guid=guid)
    assert auth.await_count == 2
    assert json.loads((state / f"{guid}.receipt.json").read_text()) == {
        "status": "publication_outcome_unknown"
    }


@pytest.mark.asyncio
async def test_exact_target_single_state_and_success_receipt(tmp_path, monkeypatch):
    owner, channel, paths, _ = case(tmp_path)
    guid, images = gallery.prepare(owner, channel, "123", "Коты", paths)
    state = tmp_path / "operator"
    settings = SimpleNamespace(
        CATRULER_DAILY_OWNER_ID=str(owner),
        CATRULER_DAILY_CHANNEL_ID=str(channel),
        CATRULER_DAILY_GROUP_ID="123",
        CATRULER_DAILY_STATE_DIR=str(tmp_path / "cron"),
        CATRULER_GALLERY_STATE_DIR=str(state),
    )
    auth = AsyncMock(return_value=object())
    monkeypatch.setattr(gallery, "get_settings", lambda: settings)
    monkeypatch.setattr(gallery, "authorize", auth)
    result = await gallery.send(
        owner, channel, "123", "Коты", tmp_path / "other", guid, images
    )
    assert result["status"] == "target_or_state_not_authorized"
    result = await gallery.send(owner, channel, "999", "Коты", state, guid, images)
    assert result["status"] == "target_or_state_not_authorized"
    auth.assert_not_awaited()
    publish = AsyncMock(
        return_value=SimpleNamespace(
            success=True,
            unknown_outcome=False,
            post_id="99",
            post_url="https://invalid",
        )
    )
    monkeypatch.setattr(
        gallery, "VKAdapter", lambda _: SimpleNamespace(publish_gallery=publish)
    )
    result = await gallery.send(owner, channel, "123", "Коты", state, guid, images)
    assert result == {
        "status": "published",
        "post_id": "99",
        "post_url": "https://vk.com/wall-123_99",
        "receipt_saved": True,
    }
    receipt = state / f"{guid}.receipt.json"
    assert receipt.stat().st_mode & 0o077 == 0
    assert json.loads(receipt.read_text()) == {
        key: value for key, value in result.items() if key != "receipt_saved"
    }


@pytest.mark.asyncio
async def test_renewable_authorization_sets_ru_flag_and_never_falls_back(
    tmp_path, monkeypatch
):
    owner, channel = uuid4(), uuid4()

    class Session:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            pass

    engine = SimpleNamespace(dispose=AsyncMock())
    monkeypatch.setattr(gallery, "create_async_engine", lambda *_a, **_kw: engine)
    monkeypatch.setattr(gallery, "async_sessionmaker", lambda _: Session)
    monkeypatch.setattr(
        gallery.channel_repo,
        "get_by_id",
        AsyncMock(
            return_value=SimpleNamespace(
                user_id=owner,
                is_active=True,
                platform=gallery.PlatformEnum.vk,
                vk_config=SimpleNamespace(
                    group_id="123", community_token="group-fixture"
                ),
            )
        ),
    )
    monkeypatch.setattr(
        gallery,
        "load_grant",
        lambda *_a, **_kw: pytest.fail("unexpected legacy fallback"),
    )
    settings = SimpleNamespace(
        database_url="synthetic",
        VK_ID_REFRESH_ENABLED=True,
        VK_ID_REFRESH_FILE=str(tmp_path / "refresh"),
        VK_PHOTO_AUTH_FILE=str(tmp_path / "legacy"),
        VK_ID_REFRESH_CLIENT_ID="app",
        VK_ID_REFRESH_REDIRECT_URI="https://invalid",
        VK_ID_REFRESH_USER_ID="1",
    )
    monkeypatch.setattr(
        gallery, "renewable_photo_token", lambda *_a, **_kw: "photo-fixture"
    )
    platform = await gallery.authorize(settings, owner, channel, "123")
    assert platform.vk_id_photo_api is True
    monkeypatch.setattr(gallery, "renewable_photo_token", lambda *_a, **_kw: None)
    assert await gallery.authorize(settings, owner, channel, "123") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("mismatch", ["owner", "group", "inactive"])
async def test_db_mismatches_never_load_grants_or_publish(
    tmp_path, monkeypatch, mismatch
):
    owner, channel, paths, _ = case(tmp_path)
    guid, images = gallery.prepare(owner, channel, "123", "Коты", paths)
    state = tmp_path / "operator"

    class Session:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            pass

    engine = SimpleNamespace(dispose=AsyncMock())
    monkeypatch.setattr(gallery, "create_async_engine", lambda *_a, **_kw: engine)
    monkeypatch.setattr(gallery, "async_sessionmaker", lambda _: Session)
    row = SimpleNamespace(
        user_id=uuid4() if mismatch == "owner" else owner,
        is_active=mismatch != "inactive",
        platform=gallery.PlatformEnum.vk,
        vk_config=SimpleNamespace(
            group_id="999" if mismatch == "group" else "123",
            community_token="group-fixture",
        ),
    )
    monkeypatch.setattr(gallery.channel_repo, "get_by_id", AsyncMock(return_value=row))
    monkeypatch.setattr(
        gallery,
        "get_settings",
        lambda: SimpleNamespace(
            database_url="synthetic",
            CATRULER_DAILY_OWNER_ID=str(owner),
            CATRULER_DAILY_CHANNEL_ID=str(channel),
            CATRULER_DAILY_GROUP_ID="123",
            CATRULER_DAILY_STATE_DIR=str(tmp_path / "cron"),
            CATRULER_GALLERY_STATE_DIR=str(state),
        ),
    )

    def forbidden(*_args, **_kwargs):
        pytest.fail("unverified DB channel must not access grants or publisher")

    monkeypatch.setattr(gallery, "load_grant", forbidden)
    monkeypatch.setattr(gallery, "renewable_photo_token", forbidden)
    monkeypatch.setattr(gallery, "VKAdapter", forbidden)
    result = await gallery.send(owner, channel, "123", "Коты", state, guid, images)
    assert result["status"] == "vk_authorization_required"
    assert not state.exists()
    engine.dispose.assert_awaited_once()


@pytest.mark.parametrize("option", ["--owner", "--channel"])
def test_malformed_uuid_never_loads_settings(tmp_path, monkeypatch, option):
    _, _, _, argv = case(tmp_path)
    argv[argv.index(option) + 1] = "not-a-uuid"
    monkeypatch.setattr(
        gallery, "get_settings", lambda: pytest.fail("settings before CLI validation")
    )
    with pytest.raises(SystemExit) as exc:
        gallery.main(argv)
    assert exc.value.code == 2
