import json
import os
import subprocess
import sys
import threading
from types import SimpleNamespace
from urllib.parse import parse_qs

import httpx
import pytest

from app.core.services.posters import vk_id_refresh as refresh
from app.core.settings import get_settings
from app.core.utils.crypto import decrypt
from tools import vk_id_refresh_once as cli

NOW = 1_798_000_000
CHANNEL = "123e4567-e89b-12d3-a456-426614174000"
GROUP = "101001101"
CLIENT = "202002202"
USER = "303003303"
REDIRECT = "https://example.test/vk/callback"
MARKER = {"kind": "vk_id_rotation_requires_reauthorization"}


@pytest.fixture
def scope(tmp_path, monkeypatch):
    legacy = tmp_path / "legacy.grant"
    original = b"unchanged fake legacy control"
    legacy.write_bytes(original)
    path = tmp_path / "vk-id.grant"
    settings = SimpleNamespace(
        VK_ID_STANDALONE_REFRESH_ENABLED=True,
        VK_ID_REFRESH_FILE=str(path),
        VK_PHOTO_AUTH_FILE=str(legacy),
        CATRULER_DAILY_CHANNEL_ID=CHANNEL,
        CATRULER_DAILY_GROUP_ID=GROUP,
        VK_ID_REFRESH_CLIENT_ID=CLIENT,
        VK_ID_REFRESH_USER_ID=USER,
        VK_ID_REFRESH_REDIRECT_URI=REDIRECT,
    )
    monkeypatch.setattr(cli, "get_settings", lambda: settings)
    monkeypatch.setattr(refresh.time, "time", lambda: NOW)
    yield path, legacy, settings
    assert legacy.read_bytes() == original


def _grant(path, expiry, **kwargs):
    refresh._write(
        path,
        {
            "kind": "vk_id_renewable_photos",
            "channel_id": CHANNEL,
            "group_id": GROUP,
            "client_id": CLIENT,
            "user_id": USER,
            "redirect_uri": REDIRECT,
            "device_id": "fake-secret-device",
            "access_token": "fixture.old.access.token.000",
            "refresh_token": "fixture.old.refresh.token.000",
            "expires_at": expiry,
        }
        | kwargs,
    )


def _read(path):
    return json.loads(decrypt(path.read_text()))


def _assert_status(capsys, expected):
    stdout, stderr = capsys.readouterr()
    assert json.loads(stdout) == {"status": expected}
    assert not stderr


def _exchange_mock(monkeypatch, fn):
    original = httpx.Client

    def fake(*, timeout, follow_redirects, trust_env):
        assert timeout.connect == 5
        assert follow_redirects is False and trust_env is False
        return original(transport=httpx.MockTransport(fn))

    monkeypatch.setattr(refresh.httpx, "Client", fake)


def _forbid(monkeypatch):
    def deny(*args, **kwargs):
        pytest.fail("unexpected network client")

    monkeypatch.setattr(refresh.httpx, "Client", deny)


def _reply(request, **overrides):
    assert request.method == "POST"
    assert request.url.copy_with(query=None) == httpx.URL(refresh.ENDPOINT)
    assert dict(request.url.params).keys() == {
        "grant_type",
        "client_id",
        "redirect_uri",
        "device_id",
        "state",
    }
    assert request.url.params["grant_type"] == "refresh_token"
    assert request.url.params["client_id"] == CLIENT
    assert request.url.params["redirect_uri"] == REDIRECT
    assert parse_qs(request.content.decode()) == {
        "refresh_token": ["fixture.old.refresh.token.000"]
    }
    return httpx.Response(
        200,
        json={
            "state": request.url.params["state"],
            "scope": "photos",
            "user_id": USER,
            "token_type": "Bearer",
            "access_token": "fixture.new.access.token.000",
            "refresh_token": "fixture.new.refresh.token.000",
            "expires_in": 3600,
        }
        | overrides,
    )


@pytest.mark.parametrize(
    "kind",
    ["absent", "not_due", "legacy", "bad_binding", "bad_device", "alias", "hardlink"],
)
def test_idle_or_untrusted_grants_are_never_sent(kind, scope, monkeypatch, capsys):
    path, legacy, settings = scope
    _forbid(monkeypatch)
    expected = "invalid_configuration_or_grant"
    if kind == "absent":
        expected = "not_enrolled"
    elif kind == "not_due":
        _grant(path, NOW + 901)
        expected = "not_due"
    elif kind == "legacy":
        _grant(path, NOW, kind="legacy")
    elif kind == "bad_binding":
        _grant(path, NOW, group_id="1")
    elif kind == "bad_device":
        _grant(path, NOW, device_id=["fake-malformed"])
    elif kind == "alias":
        settings.VK_ID_REFRESH_FILE = str(legacy)
    elif kind == "hardlink":
        os.link(legacy, path)
    result = cli.main([])
    assert result == int(expected == "invalid_configuration_or_grant")
    _assert_status(capsys, expected)
    if kind in {"absent", "alias", "hardlink"}:
        assert not path.with_suffix(".grant.lock").exists()


def test_independent_gate_defaults_to_disabled(scope, monkeypatch, capsys):
    path, _, settings = scope
    _grant(path, NOW)
    _forbid(monkeypatch)
    before = path.read_bytes()
    settings.VK_ID_STANDALONE_REFRESH_ENABLED = False
    settings.VK_ID_REFRESH_ENABLED = True
    assert cli.main([]) == 0
    _assert_status(capsys, "disabled")
    assert path.read_bytes() == before
    assert not path.with_suffix(".grant.lock").exists()


def test_exchanges_once_and_durably_rotates(scope, monkeypatch, capsys):
    path, _, _ = scope
    _grant(path, NOW + 900)
    requests = []

    def respond(request):
        requests.append(request)
        assert _read(path) == MARKER
        return _reply(request)

    _exchange_mock(monkeypatch, respond)
    assert cli.main([]) == 0
    _assert_status(capsys, "rotated")
    assert _read(path)["expires_at"] == NOW + 3600
    assert _read(path)["refresh_token"].startswith("fixture.new")
    assert cli.main([]) == 0
    _assert_status(capsys, "not_due")
    assert len(requests) == 1


@pytest.mark.parametrize(
    "failure",
    [
        "timeout",
        "wrong_scope",
        "wrong_user",
        "stale_state",
        "same_refresh",
        "server_error",
    ],
)
def test_ambiguous_or_invalid_reply_never_replays(failure, scope, monkeypatch, capsys):
    path, _, _ = scope
    _grant(path, NOW)
    count = 0

    def respond(request):
        nonlocal count
        count += 1
        assert _read(path) == MARKER
        if failure == "timeout":
            raise httpx.ReadTimeout("fake-secret-diagnostic", request=request)
        if failure == "server_error":
            return httpx.Response(500, text="ignore fake-secret-body")
        overrides = {
            "wrong_scope": {"scope": "wall"},
            "wrong_user": {"user_id": "99"},
            "stale_state": {"state": "unmatched"},
            "same_refresh": {"refresh_token": "fixture.old.refresh.token.000"},
        }
        return _reply(request, **overrides[failure])

    _exchange_mock(monkeypatch, respond)
    assert cli.main([]) == 1
    _assert_status(capsys, "reauthorization_required")
    assert _read(path) == MARKER
    assert cli.main([]) == 1
    _assert_status(capsys, "reauthorization_required")
    assert count == 1


def test_parallel_invocation_never_exchanges_twice(scope, monkeypatch, capsys):
    path, _, _ = scope
    _grant(path, NOW)
    started, release = threading.Event(), threading.Event()

    def respond(request):
        started.set()
        assert release.wait(5)
        return _reply(request)

    _exchange_mock(monkeypatch, respond)
    result = []
    worker = threading.Thread(target=lambda: result.append(cli.main([])))
    worker.start()
    try:
        assert started.wait(5)
        assert cli.main([]) == 0
        _assert_status(capsys, "already_running")
    finally:
        release.set()
        worker.join(timeout=6)
    assert result == [0]
    _assert_status(capsys, "rotated")


@pytest.mark.parametrize("enabled", [False, True])
def test_actual_module_entrypoint_absent(scope, enabled):
    path, legacy, _ = scope
    result = subprocess.run(
        [sys.executable, "-m", "tools.vk_id_refresh_once"],
        env=os.environ
        | {
            "ENCRYPTION_KEY": get_settings().ENCRYPTION_KEY,
            "VK_ID_STANDALONE_REFRESH_ENABLED": "true" if enabled else "false",
            "VK_ID_REFRESH_FILE": str(path),
            "VK_PHOTO_AUTH_FILE": str(legacy),
            "CATRULER_DAILY_CHANNEL_ID": CHANNEL,
            "CATRULER_DAILY_GROUP_ID": GROUP,
            "VK_ID_REFRESH_CLIENT_ID": CLIENT,
            "VK_ID_REFRESH_USER_ID": USER,
            "VK_ID_REFRESH_REDIRECT_URI": REDIRECT,
        },
        capture_output=True,
        timeout=5,
        check=False,
    )
    assert result.returncode == 0
    assert json.loads(result.stdout) == {
        "status": "not_enrolled" if enabled else "disabled"
    }
    assert not result.stderr
