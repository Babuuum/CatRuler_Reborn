from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

import httpx
import pytest
from cryptography.fernet import Fernet

from app.core.services.posters import vk_id_refresh
from tools import vk_id_enroll as enroll

REDIRECT = "https://example.test/registered"
CALLBACK = REDIRECT + "?code=local-code&device_id=local-device&state=state"


@pytest.mark.parametrize(
    "callback",
    [
        "https://other.test/registered?code=x&device_id=y&state=state",
        "https://example.test/unregistered?code=x&device_id=y&state=state",
        CALLBACK + "#fragment",
        CALLBACK + "&code=second",
        CALLBACK + "&unknown=a&unknown=b",
        CALLBACK.replace("state=state", "state=wrong"),
        CALLBACK.replace("code=local-code", "code="),
        CALLBACK.replace("example.test", "login@example.test"),
    ],
)
def test_bad_callbacks(callback):
    with pytest.raises((ValueError, KeyError)):
        enroll.parse_callback(callback, REDIRECT, "state")


def test_official_authorization_parameters():
    url = urlsplit(
        enroll.authorization_url(
            "14", REDIRECT, "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk", "state"
        )
    )
    assert (url.scheme, url.netloc, url.path) == ("https", "id.vk.ru", "/authorize")
    params = parse_qs(url.query)
    assert params["scope"] == ["photos"]
    assert params["response_type"] == ["code"]
    assert params["code_challenge_method"] == ["S256"]
    assert params["code_challenge"] == ["E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"]


@pytest.mark.parametrize(
    "case", ["ok", "wrong_state", "wrong_user", "no_scope", "existing"]
)
def test_hidden_cli(tmp_path, monkeypatch, capsys, case):
    tmp_path.chmod(0o700)
    path = tmp_path / "grant"
    settings = SimpleNamespace(
        VK_ID_REFRESH_FILE=str(path),
        VK_PHOTO_AUTH_FILE=str(tmp_path / "legacy"),
        VK_ID_REFRESH_CLIENT_ID="14",
        VK_ID_REFRESH_USER_ID="13",
        VK_ID_REFRESH_REDIRECT_URI=REDIRECT,
        CATRULER_DAILY_CHANNEL_ID=str(uuid4()),
        CATRULER_DAILY_GROUP_ID="12",
    )
    monkeypatch.setattr(enroll, "get_settings", lambda: settings)
    monkeypatch.setattr(enroll, "setup_logging", lambda: None)
    monkeypatch.setattr(enroll.sys.stdin, "isatty", lambda: True)
    monkeypatch.setattr(enroll.getpass, "getpass", lambda prompt: CALLBACK)
    monkeypatch.setattr(
        enroll.secrets,
        "token_urlsafe",
        lambda size: "state" if size == 32 else "v" * 64,
    )
    key = Fernet(Fernet.generate_key())
    monkeypatch.setattr(
        vk_id_refresh, "encrypt", lambda s: key.encrypt(s.encode()).decode()
    )
    requests = []
    verified = []

    def send(request):
        requests.append(request)
        assert str(request.url.copy_with(query=None)) == "https://id.vk.ru/oauth2/auth"
        assert request.content == b"code=local-code"
        assert request.url.params["code_verifier"] == "v" * 64
        assert request.url.params["device_id"] == "local-device"
        return httpx.Response(
            200,
            json={
                "state": "bad" if case == "wrong_state" else "state",
                "access_token": "a" * 24,
                "refresh_token": "r" * 24,
                "token_type": "bearer",
                "expires_in": 3600,
                "scope": "wall" if case == "no_scope" else "photos",
                "user_id": 99 if case == "wrong_user" else 13,
            },
        )

    original = httpx.Client
    monkeypatch.setattr(
        httpx,
        "Client",
        lambda **kw: original(transport=httpx.MockTransport(send), **kw),
    )
    monkeypatch.setattr(
        vk_id_refresh, "verify_photo_rights", lambda *a, **_: verified.append(a[2:])
    )
    if case == "existing":
        path.write_text("unchanged")
    assert enroll.main() == (0 if case == "ok" else 1)
    captured = capsys.readouterr()
    output = captured.out + captured.err
    assert (
        "local-code" not in output and "r" * 24 not in output and "v" * 64 not in output
    )
    assert len(requests) == (0 if case == "existing" else 1)
    assert verified == ([("13", "12")] if case == "ok" else [])
    if case == "ok":
        assert key.decrypt(path.read_bytes())
        assert (path.stat().st_mode & 0o777) == 0o600
    elif case == "existing":
        assert path.read_text() == "unchanged"
    else:
        assert not path.exists()
