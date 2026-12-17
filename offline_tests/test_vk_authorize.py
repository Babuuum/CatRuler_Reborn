import asyncio
import time
from urllib.parse import parse_qs, urlencode, urlsplit
from uuid import uuid4

import httpx
import pytest

from app.core.services.posters import poster, vk_auth
from tests.environment import configure_test_settings

USER_TOKEN = "synthetic.user.token.for.photos"
WALL_TOKEN = "synthetic-community-key"


@pytest.fixture(autouse=True)
def settings():
    configure_test_settings()


def callback(**changes):
    values = {
        "access_token": USER_TOKEN,
        "user_id": "42",
        "expires_in": "86400",
        "state": "expected",
        **changes,
    }
    return "https://oauth.vk.ru/blank.html#" + urlencode(values)


def test_oauth_only_requests_photos_and_checks_state():
    params = parse_qs(urlsplit(vk_auth.authorization_url("52208947", "expected")).query)
    assert params["scope"] == ["photos"]
    assert params["state"] == ["expected"]
    assert vk_auth.parse_callback(callback(), "expected") == (USER_TOKEN, "42", 86400)


@pytest.mark.parametrize(
    "value",
    [
        callback(state="wrong"),
        callback(expires_in="0"),
        callback(expires_in="86401"),
        callback() + "&access_token=extra",
        callback().replace("oauth.vk.ru", "oauth.vk.ru.invalid"),
        callback().replace("blank.html#", "blank.html?token=x#"),
    ],
)
def test_invalid_callback_never_leaks_token(value):
    with pytest.raises(vk_auth.VKAuthError) as err:
        vk_auth.parse_callback(value, "expected")
    assert USER_TOKEN not in str(err.value)


def test_encrypted_expiring_grant_binds_exact_channel(tmp_path):
    path = tmp_path / "grant"
    channel = uuid4()
    vk_auth.write_grant(path, channel, "123", USER_TOKEN, int(time.time()) + 3600)
    assert USER_TOKEN not in path.read_text()
    assert vk_auth.load_grant(str(path), channel, "123") == USER_TOKEN
    assert vk_auth.load_grant(str(path), uuid4(), "123") is None
    assert vk_auth.load_grant(str(path), channel, "124") is None
    symlink = tmp_path / "link"
    symlink.symlink_to(path)
    assert vk_auth.load_grant(str(symlink), channel, "123") is None
    path.chmod(0o644)
    assert vk_auth.load_grant(str(path), channel, "123") is None
    vk_auth.write_grant(path, channel, "123", USER_TOKEN, int(time.time()) + 30)
    assert vk_auth.load_grant(str(path), channel, "123") is None


@pytest.mark.parametrize("match, upload", [(True, True), (False, True), (True, False)])
def test_verify_sent_only_to_vk_and_never_mutates(match, upload):
    calls = []

    def respond(request):
        calls.append(request.url.path)
        assert request.url.host == "api.vk.com"
        assert request.method == "POST"
        assert USER_TOKEN not in str(request.url)
        assert parse_qs(request.content.decode())["access_token"] == [USER_TOKEN]
        if request.url.path.endswith("users.get"):
            return httpx.Response(200, json={"response": [{"id": 42 if match else 9}]})
        return httpx.Response(
            200,
            json=(
                {"response": {"upload_url": "https://pu.vk.com/upload"}}
                if upload
                else {"error": {"error_code": 15, "error_msg": USER_TOKEN}}
            ),
        )

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        if match and upload:
            vk_auth.verify_photo_rights(client, USER_TOKEN, "42", "123")
        else:
            with pytest.raises(vk_auth.VKAuthError) as err:
                vk_auth.verify_photo_rights(client, USER_TOKEN, "42", "123")
            assert USER_TOKEN not in str(err.value)
    assert calls == ["/method/users.get"] + (
        ["/method/photos.getWallUploadServer"] if match else []
    )


@pytest.mark.parametrize(
    "photo_token, allowed", [(USER_TOKEN, True), (None, True), (USER_TOKEN, False)]
)
def test_photo_credentials_do_not_cross_to_wall_or_upload_host(
    monkeypatch, photo_token, allowed
):
    calls = []

    def respond(request):
        calls.append(request.url.path)
        if request.url.path == "/upload":
            assert request.url.host == "pu.vk.com"
            assert USER_TOKEN.encode() not in request.content
            assert WALL_TOKEN.encode() not in request.content
            assert b"image/png" in request.content
            return httpx.Response(
                200, json={"photo": "blob", "server": 1, "hash": "hash"}
            )
        assert request.url.host == "api.vk.com"
        assert not request.url.query
        params = parse_qs(request.content.decode())
        if request.url.path.endswith("wall.post"):
            assert params["access_token"] == [WALL_TOKEN]
            assert params["attachments"] == ["photo42_43"]
            return httpx.Response(200, json={"response": {"post_id": 88}})
        assert params["access_token"] == [USER_TOKEN]
        if request.url.path.endswith("photos.getWallUploadServer"):
            host = "pu.vk.com" if allowed else "vk.com.attacker.invalid"
            return httpx.Response(
                200, json={"response": {"upload_url": f"https://{host}/upload"}}
            )
        return httpx.Response(200, json={"response": [{"owner_id": 42, "id": 43}]})

    original = httpx.AsyncClient
    monkeypatch.setattr(
        poster.httpx,
        "AsyncClient",
        lambda **kw: original(transport=httpx.MockTransport(respond), **kw),
    )
    adapter = poster.VKAdapter(poster.Platform("vk", "123", WALL_TOKEN, photo_token))
    assert USER_TOKEN not in repr(adapter.platform)
    result = asyncio.run(adapter.publish("caption", b"\x89PNG\r\n\x1a\n" + b"photo"))
    assert result.success == bool(photo_token and allowed)
    if photo_token and allowed:
        assert calls == [
            "/method/photos.getWallUploadServer",
            "/upload",
            "/method/photos.saveWallPhoto",
            "/method/wall.post",
        ]
    else:
        assert "/upload" not in calls
        assert "/method/wall.post" not in calls


def test_scheduled_worker_resolves_grant_only_for_selected_channel(
    tmp_path, monkeypatch
):
    from types import SimpleNamespace

    from app.core.settings import get_settings
    from app.services.publish_service import _build_platform

    path = tmp_path / "worker-auth"
    uuid = uuid4()
    vk_auth.write_grant(path, uuid, "123", USER_TOKEN, int(time.time()) + 600)
    monkeypatch.setattr(get_settings(), "VK_PHOTO_AUTH_FILE", str(path))
    channel = SimpleNamespace(
        id=uuid,
        platform="vk",
        vk_config=SimpleNamespace(group_id="123", community_token=WALL_TOKEN),
    )
    post = SimpleNamespace(channel=channel)
    first = _build_platform(post)
    assert first.photo_token == USER_TOKEN
    assert first.token == WALL_TOKEN
    vk_auth.write_grant(path, uuid, "123", USER_TOKEN + ".new", int(time.time()) + 600)
    assert _build_platform(post).photo_token == USER_TOKEN + ".new"
    channel.id = uuid4()
    assert _build_platform(post).photo_token is None


@pytest.mark.parametrize(
    "data",
    [
        None,
        {"response": {"post_id": True}},
        {"response": {}},
        {"error": {}},
        {"response": {"post_id": -4}},
    ],
)
def test_wall_ambiguous_success_never_retried(monkeypatch, data):
    calls = []

    def respond(request):
        calls.append(request.url.path)
        if data is None:
            return httpx.Response(200, content=b"not json")
        return httpx.Response(200, json=data)

    original = httpx.AsyncClient
    monkeypatch.setattr(
        poster.httpx,
        "AsyncClient",
        lambda **kw: original(transport=httpx.MockTransport(respond), **kw),
    )
    result = asyncio.run(
        poster.VKAdapter(poster.Platform("vk", "123", WALL_TOKEN)).publish("text")
    )
    assert not result.success and result.unknown_outcome
    assert calls == ["/method/wall.post"]


@pytest.mark.parametrize("data", [b"", b"RIFF-webp-or-other-data"])
def test_empty_or_invalid_image_never_becomes_a_text_only_post(monkeypatch, data):
    original = httpx.AsyncClient

    def forbidden(*args):
        pytest.fail("invalid image must not make any VK calls")

    monkeypatch.setattr(
        poster.httpx,
        "AsyncClient",
        lambda **kw: original(transport=httpx.MockTransport(forbidden), **kw),
    )
    result = asyncio.run(
        poster.VKAdapter(poster.Platform("vk", "123", WALL_TOKEN, USER_TOKEN)).publish(
            "caption", data
        )
    )
    assert not result.success and not result.unknown_outcome


@pytest.mark.parametrize(
    "case,ttl,status,code",
    [
        ("valid", 901, "ready_local", 0),
        ("valid", 900, "insufficient_validity", 1),
        ("valid", 899, "insufficient_validity", 1),
        ("valid", 0, "expired", 1),
        ("valid", -20, "expired", 1),
        ("wrong_group", 1000, "grant_unavailable_or_mismatched", 1),
        ("wrong_channel", 1000, "grant_unavailable_or_mismatched", 1),
        ("corrupt", 1000, "grant_unavailable_or_mismatched", 1),
        ("wrong_key", 1000, "grant_unavailable_or_mismatched", 1),
        ("malformed_expiry", 10**400, "grant_unavailable_or_mismatched", 1),
        ("absent", 1000, "grant_unavailable_or_mismatched", 1),
    ],
)
def test_authorization_check_only_local(
    tmp_path, monkeypatch, capsys, case, ttl, status, code
):
    import json
    from types import SimpleNamespace

    from cryptography.fernet import Fernet

    from tools import vk_authorize

    secret_path = tmp_path / "private-grant-name"
    channel = uuid4()
    now = 1760000000
    monkeypatch.setattr(vk_auth.time, "time", lambda: now)
    if case not in {"corrupt", "absent"}:
        vk_auth.write_grant(secret_path, channel, "123", USER_TOKEN, now + ttl)
    elif case == "corrupt":
        secret_path.write_text("invalid ciphertext")
        secret_path.chmod(0o600)
    if case == "wrong_key":
        monkeypatch.setattr(
            vk_auth,
            "decrypt",
            lambda value: Fernet(Fernet.generate_key()).decrypt(value.encode()),
        )
    monkeypatch.setattr(
        vk_authorize,
        "get_settings",
        lambda: SimpleNamespace(VK_PHOTO_AUTH_FILE=str(secret_path)),
    )

    def forbidden(*args, **kwargs):
        pytest.fail("metadata check must not authenticate, access VK, or write grants")

    monkeypatch.setattr(vk_authorize.httpx, "Client", forbidden)
    monkeypatch.setattr(vk_authorize, "write_grant", forbidden)
    monkeypatch.setattr(vk_authorize.getpass, "getpass", forbidden)
    existing = secret_path.read_bytes() if secret_path.exists() else None
    assert (
        vk_authorize.main(
            [
                "--check-authorization",
                "--channel-id",
                str(uuid4() if case == "wrong_channel" else channel),
                "--group-id",
                "124" if case == "wrong_group" else "123",
            ]
        )
        == code
    )
    out = capsys.readouterr()
    assert not out.err
    assert all(
        value not in out.out for value in (USER_TOKEN, str(secret_path), str(channel))
    )
    assert json.loads(out.out) == {
        "status": status,
        "expires_at_unix": now + ttl if case == "valid" else None,
        "remaining_seconds": max(0, ttl) if case == "valid" else None,
        "min_valid_seconds": 900,
        "db_verified": False,
        "vk_verified": False,
    }
    assert (secret_path.read_bytes() if secret_path.exists() else None) == existing
