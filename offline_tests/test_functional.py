import asyncio
import json
from email.utils import formatdate
from types import SimpleNamespace

import httpx
import pytest

from app.core.services.generation.free_only import FreeOnlyGuard, FreeStatus
from app.core.services.generation.post_generator import (
    APIConfig,
    PostGenerator,
    ProviderError,
)
from app.core.services.posters.poster import PublishResult
from tools.functional.generation import PROMPTS
from tools.functional.generation import run as generate_run
from tools.functional.vk import run as vk_run

SETTINGS = SimpleNamespace(
    OPEN_ROUTER_API_KEY="SYNTHETIC", HUGGING_FACE_API_KEY="", POLLEN_API_KEY=""
)


@pytest.fixture(autouse=True)
def mocked_generation_policy(monkeypatch):
    from unittest.mock import AsyncMock

    from tools.functional import generation

    monkeypatch.setattr(generation, "require_model", AsyncMock())


def check(
    config=None, *, remaining=2, cap=0, price="0", malformed=False, freshness="fresh"
):
    seen = []

    def respond(request):
        seen.append(request)
        headers = {} if freshness == "missing" else {"Date": formatdate(usegmt=True)}
        if freshness == "cached":
            headers["Age"] = "100"

        assert "SYNTHETIC" not in str(request.url)
        if request.url.path.endswith("/key"):
            return httpx.Response(
                200,
                headers=headers,
                json={
                    "data": {
                        "limit": cap,
                        "free_model_daily_requests": {
                            "remaining": remaining,
                            "used": 2 - remaining,
                            "limit": 2,
                        },
                    }
                },
            )
        return httpx.Response(
            200,
            headers=headers,
            json={
                "data": (
                    []
                    if malformed
                    else [
                        {
                            "id": "model:free",
                            "pricing": {"prompt": price, "completion": "0"},
                        }
                    ]
                )
            },
        )

    async def invoke():
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            return await FreeOnlyGuard().check(
                config
                or APIConfig(
                    "https://openrouter.ai/api/v1/chat/completions",
                    "SYNTHETIC",
                    "model:free",
                    "open_router",
                ),
                client,
            )

    return asyncio.run(invoke()), seen


@pytest.mark.parametrize(
    "kwargs,expected",
    [
        ({}, "unknown"),
        ({"remaining": 0}, "exhausted"),
        ({"cap": None}, "blocked"),
        ({"cap": 1}, "blocked"),
        ({"price": "0.01"}, "blocked"),
        ({"malformed": True}, "unknown"),
    ],
)
def test_contract(kwargs, expected):
    status, _ = check(**kwargs)
    assert status.status == expected
    if not kwargs:
        assert status.remaining == 2 and status.reset_at
        assert not status.allowed
        assert status.reason == "zero_cap_live_readiness_unverified"


@pytest.mark.parametrize(
    "provider,model",
    [
        ("pollen", "flux"),
        ("hugging_face", "x"),
        ("hugging_face_spaces", "x"),
        ("open_router", "paid"),
    ],
)
def test_no_preflight_for_unsupported(provider, model):
    status, seen = check(
        APIConfig(
            "https://openrouter.ai/api/v1/chat/completions",
            "SYNTHETIC",
            model,
            provider,
        )
    )
    assert not status.allowed and not seen


@pytest.mark.parametrize("method", ["generate", "generate_text", "generate_image"])
def test_dispatch_denied(method):
    generator = PostGenerator(SETTINGS)

    class Guard:
        async def check(self, *args):
            return FreeStatus("stale", "check_expired")

    generator._free_guard = Guard()

    async def forbidden(*args):
        pytest.fail("model dispatch forbidden")

    generator._text_router = {k: forbidden for k in generator._text_router}
    generator._image_router = {k: forbidden for k in generator._image_router}
    with pytest.raises(ProviderError, match="stale"):
        asyncio.run(getattr(generator, method)("prompt"))


def test_vk_cleanup_and_ambiguity():
    calls = []

    class Fake:
        def __init__(self, *args, **kwargs):
            pass

        async def publish(self, text):
            calls.append("create")
            return PublishResult("vk", "123", True, "42")

        async def delete_post(self, post_id):
            calls.append(("delete", post_id))
            return True

        async def post_absent(self, post_id):
            calls.append(("absent", post_id))
            return True

    report = asyncio.run(vk_run("123", "fake", dedicated=True, registry={"vk": Fake}))
    assert report["absence"] is True
    assert calls == ["create", ("delete", "42"), ("absent", "42")]

    class Ambiguous(Fake):
        async def publish(self, text):
            calls.append("create")
            raise TimeoutError("sensitive")

    calls.clear()
    report = asyncio.run(
        vk_run("123", "fake", dedicated=True, registry={"vk": Ambiguous})
    )
    assert calls == ["create"] and report["result"] == "ambiguous"
    assert "sensitive" not in json.dumps(report)


def test_generation_isolation(tmp_path):
    class Fake:
        _text_registry = {
            k: SimpleNamespace(provider="fake", model=k) for k in ("one", "two")
        }
        _image_registry = {
            k: SimpleNamespace(provider="fake", model=k) for k in ("blocked", "allowed")
        }

        async def provider_status(self, key, **kwargs):
            return (
                FreeStatus("unsupported", "policy_missing")
                if key == "blocked"
                else FreeStatus("available", "fake", 2)
            )

        async def generate_text(self, prompt):
            raise RuntimeError("SYNTHETIC")

        async def generate_image(self, prompt):
            assert prompt in PROMPTS
            return png_bytes(), "fake"

    entries = asyncio.run(
        generate_run(tmp_path / "artifacts", Fake(), db=object(), all_models=True)
    )
    assert len(entries) == 8
    assert [e["result"] for e in entries].count("saved") == 2
    assert [e["result"] for e in entries].count("skipped") == 2
    assert "SYNTHETIC" not in (tmp_path / "artifacts/manifest.json").read_text()


def test_vk_http_contract(monkeypatch):
    original = httpx.AsyncClient

    def reply(request):
        assert "fake-token" not in str(request.url)
        assert b"access_token=fake-token" in request.content
        if request.url.path.endswith("wall.post"):
            return httpx.Response(200, json={"response": {"post_id": 42}})
        if request.url.path.endswith("wall.delete"):
            return httpx.Response(200, json={"response": 1})
        return httpx.Response(200, json={"response": {"items": []}})

    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kw: original(transport=httpx.MockTransport(reply), **kw),
    )
    report = asyncio.run(vk_run("123", "fake-token", dedicated=True))
    assert report["cleanup"] == "deleted" and report["absence"] is True


def test_guard_rechecks_every_dispatch():
    generator = PostGenerator(SETTINGS)
    calls = []

    class Guard:
        async def check(self, *args):
            calls.append("check")
            return (
                FreeStatus("available", "fake", 1)
                if len(calls) == 1
                else FreeStatus("exhausted", "free_request_limit", 0)
            )

    generator._free_guard = Guard()

    async def handler(*args):
        return "ok"

    generator._text_router["open_router"] = handler

    async def invoke():
        assert await generator.generate_text("a") == ("ok", "open_router")
        with pytest.raises(ProviderError, match="exhausted"):
            await generator.generate_text("b")

    asyncio.run(invoke())
    assert calls == ["check", "check"]


def test_stale_check(monkeypatch):
    from datetime import UTC, datetime, timedelta

    from app.core.services.generation import free_only

    class Clock:
        calls = 0

        @classmethod
        def now(cls, tz):
            cls.calls += 1
            return datetime(2026, 12, 16, 12, tzinfo=UTC) + timedelta(
                seconds=20 * (cls.calls - 1)
            )

    monkeypatch.setattr(free_only, "datetime", Clock)
    status, _ = check()
    assert status.status == "stale"


def test_vk_requires_explicit_scope():
    with pytest.raises(ValueError):
        asyncio.run(vk_run("123", "fake", dedicated=False))


@pytest.mark.parametrize("freshness", ["missing", "cached"])
def test_untrusted_metadata(freshness):
    status, _ = check(freshness=freshness)
    assert status.status == "stale" and status.remaining is None


def test_manifest_preserves_dispatch_denial(tmp_path):
    from app.core.services.generation.post_generator import FreeOnlyDenied

    class Fake:
        _text_registry = {
            "one": SimpleNamespace(provider="open_router", model="fake:free")
        }
        _image_registry = {}

        async def provider_status(self, *args, **kwargs):
            return FreeStatus("available", "fake", 1)

        async def generate_text(self, prompt):
            raise FreeOnlyDenied(
                "open_router", FreeStatus("exhausted", "free_request_limit", 0)
            )

    entries = asyncio.run(
        generate_run(tmp_path / "artifacts", Fake(), db=object(), all_models=True)
    )
    assert all(
        e["result"] == "skipped" and e["guard"]["status"] == "unknown" for e in entries
    )


def test_previous_utc_window_rejected(monkeypatch):
    from datetime import UTC, datetime

    from app.core.services.generation import free_only

    class Clock:
        @classmethod
        def now(cls, tz):
            return datetime(2026, 12, 17, 0, 0, 1, tzinfo=UTC)

    monkeypatch.setattr(free_only, "datetime", Clock)
    response = httpx.Response(200, headers={"Date": "Wed, 16 Dec 2026 23:59:59 GMT"})
    assert not FreeOnlyGuard._fresh(response)


def test_generation_cli_failure_exit(monkeypatch, tmp_path):
    import sys

    from tools.functional import generation

    async def failed(*args):
        return [{"result": "failed"}]

    monkeypatch.setattr(generation.os, "environ", {})
    monkeypatch.setattr(generation, "live_run", failed)
    monkeypatch.setattr(
        sys,
        "argv",
        ["generation", "--opt-in", "--all", "--output", str(tmp_path / "new")],
    )
    assert generation.main() == 1


def png_bytes():
    import struct
    import zlib

    def chunk(kind, data):
        return (
            struct.pack(">I", len(data))
            + kind
            + data
            + struct.pack(">I", zlib.crc32(kind + data))
        )

    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", 1, 1, 8, 2, 0, 0, 0))
        + chunk(b"IDAT", zlib.compress(b"\0\xff\0\0"))
        + chunk(b"IEND", b"")
    )


@pytest.mark.parametrize(
    "content",
    [b"", b"<html>bad</html>", b"fake-image", b"\xff\xd8\xff\xd9", b"RIFF1234WEBP"],
)
def test_unknown_images_rejected(content):
    from tools.functional.generation import image_extension

    with pytest.raises(ValueError):
        image_extension(content)


def test_image_extension():
    from tools.functional.generation import image_extension

    assert image_extension(png_bytes()) == "png"
    with pytest.raises(ValueError):
        image_extension(png_bytes()[:-1])


@pytest.mark.parametrize("method", ["generate", "preflight_pair"])
@pytest.mark.parametrize("denied_provider", ["open_router", "pollen"])
def test_pair_checks_both_before_dispatch(method, denied_provider):
    generator = PostGenerator(SETTINGS)
    checked = []

    class Guard:
        async def check(self, config, client):
            checked.append(config.provider)
            return (
                FreeStatus("available", "verification_failed")
                if config.provider != denied_provider
                else FreeStatus("unsupported", "no_verified_zero_cost_policy")
            )

    generator._free_guard = Guard()

    async def forbidden(*args):
        pytest.fail("must preflight both before inference")

    generator._text_router["open_router"] = forbidden
    generator._image_router["pollen"] = forbidden
    with pytest.raises(ProviderError):
        asyncio.run(
            getattr(generator, method)(*(["p"] if method == "generate" else []))
        )
    assert checked == ["open_router", "pollen"]


@pytest.mark.parametrize(
    "payload,expected",
    [
        ({"response": []}, True),
        ({"response": [{"id": 42, "owner_id": -123}]}, False),
        ({"response": [{"id": 42, "owner_id": -123, "is_deleted": 1}]}, True),
        ({"response": [{"id": 42, "owner_id": -999}]}, None),
        ({"response": [{"id": 99, "owner_id": -123}]}, None),
        ({"response": [{}]}, None),
        ({"response": [None]}, None),
        ({"response": [{"id": 42, "owner_id": -123, "is_deleted": "1"}]}, None),
        ({"error": {}, "response": []}, None),
    ],
)
def test_vk_absence_identity(monkeypatch, payload, expected):
    from app.core.services.posters.poster import Platform, VKAdapter

    original = httpx.AsyncClient
    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kw: original(
            transport=httpx.MockTransport(
                lambda req: httpx.Response(200, json=payload)
            ),
            **kw,
        ),
    )
    assert (
        asyncio.run(
            VKAdapter(
                Platform("vk", "123", "synthetic"), request_timeout=30
            ).post_absent("42")
        )
        is expected
    )


@pytest.mark.parametrize("status", [400, 429, 500, 502, 504])
def test_vk_http_failure_is_ambiguous(monkeypatch, status):
    original = httpx.AsyncClient
    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kw: original(
            transport=httpx.MockTransport(lambda req: httpx.Response(status)), **kw
        ),
    )
    report = asyncio.run(vk_run("123", "synthetic", dedicated=True))
    assert report["result"] == "ambiguous"
    assert report["post_id"] is None


def test_all_blocked_cli(monkeypatch, tmp_path, capsys):
    import sys

    from tools.functional import generation

    async def blocked(*args):
        return [{"result": "skipped"}]

    monkeypatch.setattr(generation.os, "environ", {})
    monkeypatch.setattr(generation, "live_run", blocked)
    monkeypatch.setattr(
        sys,
        "argv",
        ["generation", "--opt-in", "--all", "--output", str(tmp_path / "new")],
    )
    assert generation.main() == 2
    assert '"live_test": "blocked"' in capsys.readouterr().out


@pytest.mark.parametrize("platform,channel", [("telegram", "123"), ("vk", "999")])
def test_vk_wrong_identity_never_cleaned(platform, channel):
    class Fake:
        def __init__(self, *args, **kwargs):
            pass

        async def publish(self, text):
            return PublishResult(platform, channel, True, "42")

        async def delete_post(self, post_id):
            pytest.fail("must not delete a mismatched resource")

    report = asyncio.run(
        vk_run("123", "synthetic", dedicated=True, registry={"vk": Fake})
    )
    assert report["post_id"] is None
    assert report["result"] == "ambiguous"


@pytest.mark.parametrize(
    "payload,expected",
    [
        ({"response": 1}, True),
        ({"response": True}, False),
        ({"error": {}, "response": 1}, False),
        ({"response": "1"}, False),
    ],
)
def test_vk_strict_delete(monkeypatch, payload, expected):
    from app.core.services.posters.poster import Platform, VKAdapter

    original = httpx.AsyncClient
    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kw: original(
            transport=httpx.MockTransport(
                lambda req: httpx.Response(200, json=payload)
            ),
            **kw,
        ),
    )
    assert (
        asyncio.run(
            VKAdapter(
                Platform("vk", "123", "synthetic"), request_timeout=30
            ).delete_post("42")
        )
        is expected
    )


def test_benchmark_rejects_nonimage_and_records_identity(tmp_path):
    class Fake:
        _text_registry = {}
        _image_registry = {"safe_key": SimpleNamespace(provider="pollen", model="flux")}

        async def provider_status(self, *args, **kwargs):
            return FreeStatus("available", "verification_failed")

        async def generate_image(self, prompt):
            return b"not an image", "pollen"

    entries = asyncio.run(
        generate_run(tmp_path / "artifacts", Fake(), db=object(), all_models=True)
    )
    assert all(
        e["result"] == "failed" and e["reason"] == "invalid_image" for e in entries
    )
    assert all(
        e["registry_key"] == "safe_key"
        and e["provider"] == "pollen"
        and e["model"] == "flux"
        and e["elapsed_seconds"] >= 0
        for e in entries
    )
    assert {p.name for p in (tmp_path / "artifacts").iterdir()} == {
        "manifest.json",
        "report.html",
    }


def test_partial_cli_not_all_passed(monkeypatch, tmp_path, capsys):
    import sys

    from tools.functional import generation

    async def partial(*args):
        return [{"result": "saved"}, {"result": "skipped"}]

    monkeypatch.setattr(generation.os, "environ", {})
    monkeypatch.setattr(generation, "live_run", partial)
    monkeypatch.setattr(
        sys,
        "argv",
        ["generation", "--opt-in", "--all", "--output", str(tmp_path / "new")],
    )
    assert generation.main() == 2
    assert '"live_test": "partial"' in capsys.readouterr().out


@pytest.mark.parametrize(
    "encoded,extension",
    [
        (
            "/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAAMCAgICAgMCAgIDAwMDBAYEBAQEBAgGBgUGCQgKCgkICQkKDA8MCgsOCwkJDRENDg8QEBEQCgwSExIQEw8QEBD/2wBDAQMDAwQDBAgEBAgQCwkLEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBD/wAARCAABAAEDAREAAhEBAxEB/8QAFAABAAAAAAAAAAAAAAAAAAAACP/EABQQAQAAAAAAAAAAAAAAAAAAAAD/xAAVAQEBAAAAAAAAAAAAAAAAAAAHCf/EABQRAQAAAAAAAAAAAAAAAAAAAAD/2gAMAwEAAhEDEQA/ADoDFU3/2Q==",
            "jpg",
        ),
        (
            "UklGRjwAAABXRUJQVlA4IDAAAADQAQCdASoBAAEAAgA0JaACdLoB+AADsAD+8MQL/yC5YXXI1/8gP+QH/ID/+PIAAAA=",
            "webp",
        ),
    ],
)
def test_known_jpeg_webp_bytes(encoded, extension):
    # Fixed 1x1 red images generated locally; no decoder dependency at test time.
    import base64

    from tools.functional.generation import image_extension

    content = base64.b64decode(encoded)
    assert image_extension(content) == extension
    with pytest.raises(ValueError):
        image_extension(content[:-1])
