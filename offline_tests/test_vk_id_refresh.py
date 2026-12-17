import os
from uuid import uuid4

import httpx
import pytest
from cryptography.fernet import Fernet

from app.core.services.posters import vk_id_refresh as refresh


@pytest.fixture
def scenario(monkeypatch, tmp_path):
    tmp_path.chmod(0o700)
    path = tmp_path / "grant"
    key = Fernet(Fernet.generate_key())
    monkeypatch.setattr(refresh, "encrypt", lambda s: key.encrypt(s.encode()).decode())
    monkeypatch.setattr(refresh, "decrypt", lambda s: key.decrypt(s.encode()).decode())
    channel = uuid4()
    grant = {
        "kind": "vk_id_renewable_photos",
        "channel_id": str(channel),
        "group_id": "12",
        "user_id": "13",
        "client_id": "14",
        "redirect_uri": "https://example.test/redirect",
        "device_id": "device",
        "access_token": "a" * 24,
        "refresh_token": "r" * 24,
        "expires_at": 1,
    }
    refresh._write(path, grant)

    def run(**overrides):
        args = {k: grant[k] for k in ("client_id", "redirect_uri", "user_id")}
        return refresh.renewable_photo_token(
            str(path), channel, "12", **(args | overrides)
        )

    return path, grant, run


@pytest.mark.parametrize(
    "outcome",
    ["ok", "timeout", "wrong_state", "wrong_user", "wrong_scope", "no_photos"],
)
def test_rotation(monkeypatch, scenario, outcome):
    path, grant, run = scenario
    sent = []
    observed = []

    def send(request):
        sent.append(request)
        assert request.url.host == "id.vk.ru"
        assert request.url.path == "/oauth2/auth"
        assert request.url.params["redirect_uri"] == grant["redirect_uri"]
        assert request.content.decode() == "refresh_token=" + grant["refresh_token"]
        if outcome == "timeout":
            raise httpx.ReadTimeout("mock")
        return httpx.Response(
            200,
            json={
                "state": (
                    "incorrect"
                    if outcome == "wrong_state"
                    else request.url.params["state"]
                ),
                "user_id": "99" if outcome == "wrong_user" else "13",
                "access_token": "b" * 24,
                "refresh_token": "s" * 24,
                "expires_in": 3600,
                "token_type": "Bearer",
                "scope": "wall" if outcome == "wrong_scope" else "photos, wall",
            },
        )

    def verify(client, access, user, group, **kw):
        observed.append((user, group, kw))
        if outcome == "no_photos":
            raise refresh.verify_photo_rights_error

    from app.core.services.posters.vk_auth import VKAuthError

    original = httpx.Client
    monkeypatch.setattr(
        refresh, "verify_photo_rights_error", VKAuthError("mock"), raising=False
    )
    monkeypatch.setattr(refresh, "verify_photo_rights", verify)
    monkeypatch.setattr(
        refresh.httpx,
        "Client",
        lambda **kw: original(transport=httpx.MockTransport(send), **kw),
    )
    expected = "b" * 24 if outcome == "ok" else None
    assert run() == expected
    assert run() == expected
    assert len(sent) == 1
    assert len(observed) == {"ok": 2, "no_photos": 1}.get(outcome, 0)
    assert os.stat(path).st_mode & 0o777 == 0o600
    assert grant["refresh_token"] not in path.read_text()


def test_no_http_for_wrong_binding_or_loose_file(monkeypatch, scenario):
    path, _, run = scenario

    def unexpected(**kw):
        pytest.fail("HTTP client must not be opened")

    monkeypatch.setattr(refresh.httpx, "Client", unexpected)
    assert run(client_id="15") is None
    assert run(redirect_uri="https://example.test/changed") is None
    assert run(user_id="16") is None
    path.chmod(0o644)
    assert run() is None


def test_import_checked_and_never_overwrites(monkeypatch, scenario):
    from time import time
    from uuid import UUID

    path, grant, run = scenario
    path.unlink()
    checked = []
    monkeypatch.setattr(
        refresh, "verify_photo_rights", lambda *a, **_: checked.append(a[2:])
    )
    envelope = {
        "client_id": grant["client_id"],
        "redirect_uri": grant["redirect_uri"],
        "device_id": grant["device_id"],
        "issued_at": int(time()),
        "result": {
            "user_id": 13,
            "token_type": "bearer",
            "scope": "photos",
            "expires_in": 3600,
            "access_token": grant["access_token"],
            "refresh_token": grant["refresh_token"],
        },
    }

    def provision():
        refresh.import_photo_grant(
            path,
            UUID(grant["channel_id"]),
            grant["group_id"],
            user_id=grant["user_id"],
            client_id=grant["client_id"],
            redirect_uri=grant["redirect_uri"],
            envelope=envelope,
        )

    with refresh._locked(path), pytest.raises(BlockingIOError):
        provision()
    assert not checked
    provision()
    assert checked == [("13", "12")]
    with pytest.raises(FileExistsError):
        provision()
    assert run() == grant["access_token"]
    assert checked == [("13", "12"), ("13", "12")]
