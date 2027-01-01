"""Actual PostGenerator / Provider Foundation parsing and strict transport fixtures."""

import asyncio
import struct
import zlib
from base64 import b64encode
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from PIL import Image, ImageFile

from app.core.services.generation.post_generator import PostGenerator
from app.core.services.generation.quota_denial import DefinitiveQuotaDeniedError
from app.publication_queue import generation_adapter as adapter_module
from app.publication_queue.generation_adapter import DailyGeneration, Recipe, item_bytes
from app.services.catruler_workers_free import DailyWorkersFreePolicy

ACCOUNT = "a" * 32
NOW = datetime(2026, 12, 22, 10, tzinfo=UTC)
TOKEN = "SYNTHETIC-token"


def factory(serve, *, album_delivery=False, **overrides):
    options = SimpleNamespace(
        CLOUDFLARE_API_TOKEN=TOKEN,
        CLOUDFLARE_ACCOUNT_ID=ACCOUNT,
        OPEN_ROUTER_API_KEY="",
        HUGGING_FACE_API_KEY="",
        POLLEN_API_KEY="",
    )
    row = SimpleNamespace(
        **(
            {
                "provider": "cloudflare",
                "account_id": ACCOUNT,
                "dashboard_status": "free",
                "machine_status": "unverified",
                "dashboard_observed_at": NOW,
            }
            | overrides
        )
    )
    policy = DailyWorkersFreePolicy(
        ACCOUNT, AsyncMock(return_value=row), clock=lambda: NOW
    )
    return DailyGeneration(
        options,
        policy,
        transport_factory=lambda: httpx.MockTransport(serve),
        album_delivery=album_delivery,
    )


def image(n):
    def chunk(name, body):
        return (
            struct.pack(">I", len(body))
            + name
            + body
            + struct.pack(">I", zlib.crc32(name + body))
        )

    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", 1, 1, 8, 2, 0, 0, 0))
        + chunk(b"IDAT", zlib.compress(bytes((0, n, 0, 0))))
        + chunk(b"IEND", b"")
    )


def provider_image(n):
    return encoded("JPEG") if n == 1 else image(n)


def runtime_response(n):
    if n:
        return response(n)
    return httpx.Response(
        200,
        json={
            "success": True,
            "result": {
                "choices": [
                    {"message": {"content": "Кот и дебют."}, "finish_reason": "stop"},
                ]
            },
        },
    )


def response(n):
    result = (
        {"response": "  Кот и дебют.  "}
        if n == 0
        else {"image": b64encode(provider_image(n)).decode()}
    )
    return httpx.Response(200, json={"success": True, "result": result})


def test_actual_pair_seed_and_precommit(monkeypatch):
    entered = []
    reservations = []
    constructions = []

    def make(*args, **kwargs):
        constructions.append(len(reservations))
        assert len(reservations) == len(entered) + 1
        return PostGenerator(*args, **kwargs)

    monkeypatch.setattr(adapter_module, "PostGenerator", make)

    async def serve(req):
        n = len(entered)
        entered.append(req.url.path)
        assert len(reservations) == n + 1 and req.method == "POST"
        assert req.url.host == "api.cloudflare.com"
        assert str(req.url).endswith(recipe.item(n)[2])
        if n:
            assert f"\r\n\r\n{recipe.seeds[n-1]}\r\n".encode() in await req.aread()
        return response(n)

    async def admit():
        reservations.append(len(entered))
        return True

    recipe = Recipe.from_due(ACCOUNT, NOW)

    async def run():
        g = factory(serve)
        return [await g.generate(recipe, n, admit) for n in range(5)]

    result = asyncio.run(run())
    assert result == [
        "Кот и дебют.".encode(),
        *(provider_image(n) for n in range(1, 5)),
    ]
    assert constructions == [1, 2, 3, 4, 5]
    assert len(set(recipe.seeds)) == len(set(result[1:])) == 4


def test_album_provider_input_above_delivery_cap_normalizes_before_winner():
    from random import Random

    from app.core.services.generation.provider_foundation.adapters import (
        MAX_IMAGE_BYTES,
    )
    from app.publication_queue.domain import ALBUM_FRAME_LIMIT, FRAME_LIMIT
    from app.publication_queue.generation_adapter import (
        ImagePayloadError,
        album_delivery_frame,
        image_fingerprint,
    )

    buffer = BytesIO()
    with Image.frombytes(
        "RGB", (1024, 1024), Random(17).randbytes(1024 * 1024 * 3)
    ) as im:
        im.save(buffer, "JPEG", quality=93)
    raw = buffer.getvalue()
    assert FRAME_LIMIT < len(raw) < MAX_IMAGE_BYTES

    requests = []

    async def serve(request):
        requests.append(request.method)
        return httpx.Response(
            200, json={"success": True, "result": {"image": b64encode(raw).decode()}}
        )

    recipe = Recipe.from_due(ACCOUNT, NOW)

    async def run():
        with pytest.raises(ImagePayloadError):
            await factory(serve).generate(recipe, 1, AsyncMock(return_value=True))
        return await factory(serve, album_delivery=True).generate(
            recipe, 1, AsyncMock(return_value=True)
        )

    delivery = asyncio.run(run())
    assert requests == ["POST", "POST"]
    assert delivery == album_delivery_frame(raw)
    assert 0 < len(delivery) <= ALBUM_FRAME_LIMIT
    assert image_fingerprint(delivery)
    with Image.open(BytesIO(delivery)) as im:
        im.load()
        assert im.format == "JPEG" and im.width >= 800 and im.width == im.height
    for invalid in (raw[:-2], b"x" * (MAX_IMAGE_BYTES + 1)):
        with pytest.raises(ImagePayloadError):
            album_delivery_frame(invalid)
    # Legacy storage/delivery bound remains intact.
    with pytest.raises(ImagePayloadError):
        image_fingerprint(raw)


@pytest.mark.parametrize(
    "overrides",
    [
        {"account_id": "b" * 32},
        {"dashboard_status": "paid"},
        {"dashboard_status": "unknown"},
        {"machine_status": "paid"},
        {"dashboard_observed_at": NOW - timedelta(hours=25)},
    ],
)
def test_bad_plan_zero_client_construction(monkeypatch, overrides):
    g = factory(lambda req: pytest.fail("wire"), **overrides)
    monkeypatch.setattr(
        adapter_module,
        "PostGenerator",
        lambda *a, **k: pytest.fail("generator constructed"),
    )
    with pytest.raises(Exception, match="Direct Workers Free route denied"):
        asyncio.run(
            g.generate(Recipe.from_due(ACCOUNT, NOW), 0, AsyncMock(return_value=True))
        )


@pytest.mark.parametrize("seed", [0, -1, True, None, 2**64])
def test_bad_seed_zero_wire(monkeypatch, seed):
    g = factory(lambda req: pytest.fail("wire"))
    monkeypatch.setattr(
        adapter_module,
        "PostGenerator",
        lambda *a, **k: pytest.fail("generator constructed"),
    )
    recipe = replace(Recipe.from_due(ACCOUNT, NOW), seeds=(seed, 2, 3, 4))
    with pytest.raises(Exception, match="seed"):
        asyncio.run(g.generate(recipe, 1, AsyncMock(return_value=True)))


def test_commit_missing_never_enters_transport(monkeypatch):
    g = factory(lambda req: pytest.fail("wire"))
    monkeypatch.setattr(
        adapter_module,
        "PostGenerator",
        lambda *a, **k: pytest.fail("generator constructed"),
    )
    with pytest.raises(Exception, match="dispatch not confirmed"):
        asyncio.run(
            g.generate(Recipe.from_due(ACCOUNT, NOW), 1, AsyncMock(return_value=False))
        )


@pytest.mark.parametrize("qualified", [True, False])
def test_qualified_cap_vs_unknown_no_retry(qualified):
    count = 0

    async def serve(req):
        nonlocal count
        count += 1
        return httpx.Response(
            429,
            json={
                "success": False,
                "result": None,
                "errors": [{"code": 3036 if qualified else "3036"}],
            },
        )

    g = factory(serve)
    with pytest.raises(Exception) as err:
        asyncio.run(
            g.generate(Recipe.from_due(ACCOUNT, NOW), 0, AsyncMock(return_value=True))
        )
    assert isinstance(err.value, DefinitiveQuotaDeniedError) == qualified
    assert count == 1


@pytest.mark.parametrize(
    "ordinal,value",
    [(0, " "), (0, "А" * 401), (1, b"garbage"), (1, b"\xff\xd8\xff" + b"x" * 1048576)],
)
def test_bad_output(ordinal, value):
    with pytest.raises(ValueError):
        item_bytes(ordinal, value)


@pytest.mark.parametrize("capability", [False, None])
def test_unverified_route_seed_support_zero_client(monkeypatch, capability):
    g = factory(lambda req: pytest.fail("wire"))
    routes = dict(adapter_module.ROUTES)
    routes["cf_flux_klein"] = replace(routes["cf_flux_klein"], supports_seed=capability)
    monkeypatch.setattr(adapter_module, "ROUTES", routes)
    monkeypatch.setattr(
        adapter_module,
        "PostGenerator",
        lambda *a, **k: pytest.fail("generator constructed"),
    )
    with pytest.raises(Exception, match="seed"):
        asyncio.run(
            g.generate(Recipe.from_due(ACCOUNT, NOW), 1, AsyncMock(return_value=True))
        )


def test_wrong_endpoint_cannot_construct(monkeypatch):
    g = factory(lambda req: pytest.fail("wire"))
    routes = dict(adapter_module.ROUTES)
    routes["cf_flux_klein"] = replace(
        routes["cf_flux_klein"], model="https://gateway.ai.cloudflare.com"
    )
    monkeypatch.setattr(adapter_module, "ROUTES", routes)
    monkeypatch.setattr(
        adapter_module,
        "PostGenerator",
        lambda *a, **k: pytest.fail("generator constructed"),
    )
    with pytest.raises(Exception, match="route denied"):
        asyncio.run(
            g.generate(Recipe.from_due(ACCOUNT, NOW), 1, AsyncMock(return_value=True))
        )


def encoded(fmt, width=2, height=2, frames=1):
    output = BytesIO()
    with Image.new("RGB", (width, height), color=(1, 2, 3)) as source:
        if frames == 2:
            with Image.new("RGB", (width, height), color=(4, 5, 6)) as next_frame:
                source.save(
                    output, format=fmt, save_all=True, append_images=[next_frame]
                )
        else:
            source.save(output, format=fmt)
    return output.getvalue()


@pytest.mark.parametrize("fmt", ["PNG", "JPEG"])
def test_verify_reopen_load_and_exact_bytes(monkeypatch, fmt):
    original = Image.open
    operations = []

    def instrument(*args, **kwargs):
        opened = original(*args, **kwargs)
        verify, load = opened.verify, opened.load

        def wrapped_verify():
            operations.append("verify")
            return verify()

        def wrapped_load(*args, **kwargs):
            operations.append("load")
            return load(*args, **kwargs)

        opened.verify, opened.load = wrapped_verify, wrapped_load
        operations.append("open")
        return opened

    data = encoded(fmt)
    monkeypatch.setattr(Image, "open", instrument)
    assert item_bytes(1, data) is data
    assert operations[:3] == ["open", "verify", "open"]
    assert operations[3:] and set(operations[3:]) == {"load"}


@pytest.mark.parametrize(
    "mode",
    [
        "magic",
        "truncated_png",
        "crc",
        "jpeg_without_eoi",
        "jpeg_trailing",
        "jpeg_short_with_eoi",
        "gif",
        "webp",
        "wide_png",
        "area_png",
        "animated_png",
        "bomb_warning",
        "bomb_error",
        "format_mismatch",
        "unsafe_global",
    ],
)
def test_corrupt_image_fails_closed(monkeypatch, mode):
    import warnings

    png, jpeg = encoded("PNG"), encoded("JPEG")
    data = {
        "magic": b"\x89PNG\r\n\x1a\n" + png[-12:],
        "truncated_png": png[:40] + png[-12:],
        "crc": png[:36] + bytes([png[36] ^ 16]) + png[37:],
        "jpeg_without_eoi": jpeg[:-2],
        "jpeg_trailing": jpeg + b"garbage",
        "jpeg_short_with_eoi": jpeg[:80] + b"\xff\xd9",
    }.get(mode, png)
    if mode in ("gif", "webp"):
        data = encoded(mode.upper())
    if mode == "wide_png":
        data = encoded("PNG", 2049, 1)
    if mode == "area_png":
        data = encoded("PNG", 2048, 2048)
    if mode == "animated_png":
        data = encoded("PNG", frames=2)
    if mode in ("bomb_warning", "bomb_error"):
        monkeypatch.setattr(
            Image, "MAX_IMAGE_PIXELS", 3 if mode == "bomb_warning" else 1
        )
    if mode == "unsafe_global":
        monkeypatch.setattr(ImageFile, "LOAD_TRUNCATED_IMAGES", True)
    if mode == "format_mismatch":

        def wrong_format(*args, **kwargs):
            img = Image.new("RGB", (2, 2))
            img.format = "JPEG"
            return img

        monkeypatch.setattr(Image, "open", wrong_format)
    settings = (
        Image.MAX_IMAGE_PIXELS,
        ImageFile.LOAD_TRUNCATED_IMAGES,
        list(warnings.filters),
    )
    with pytest.raises(ValueError, match="image"):
        item_bytes(1, data)
    assert settings == (
        Image.MAX_IMAGE_PIXELS,
        ImageFile.LOAD_TRUNCATED_IMAGES,
        warnings.filters,
    )


def duplicate_pair(variant):
    """Same first pixels, demonstrably different encoded bytes."""
    from PIL.PngImagePlugin import PngInfo

    if variant in ("png_info", "png_suffix"):
        first = provider_image(2)
        if variant == "png_suffix":
            return first, first + b"bounded opaque suffix" + first[-12:]
        meta = PngInfo()
        meta.add_text("Description", "same picture")
        with Image.open(BytesIO(first)) as img:
            output = BytesIO()
            img.save(output, "PNG", pnginfo=meta, compress_level=0)
        return first, output.getvalue()
    first = provider_image(1)
    if variant == "jpeg_info":
        comment = b"same picture"
        return (
            first,
            first[:2]
            + b"\xff\xfe"
            + (len(comment) + 2).to_bytes(2, "big")
            + comment
            + first[2:],
        )
    if variant == "jpeg_suffix":
        return first, first + b"bounded opaque suffix\xff\xd9"
    if variant == "jpeg_concat":
        return first, first + encoded("JPEG", 3, 3)
    raise ValueError("unrecognized fixture")


@pytest.mark.parametrize(
    "variant", ["png_info", "png_suffix", "jpeg_info", "jpeg_suffix", "jpeg_concat"]
)
def test_first_image_fingerprint_ignores_encoded_variants(variant):
    from app.publication_queue.generation_adapter import image_fingerprint

    first, duplicate = duplicate_pair(variant)
    assert first != duplicate
    try:
        actual = image_fingerprint(duplicate)
    except ValueError:
        assert variant in {"png_suffix", "jpeg_suffix", "jpeg_concat"}
    else:
        assert actual == image_fingerprint(first)


def test_pixel_fingerprint_keeps_dimensions_pixels_and_alpha():
    from app.publication_queue.generation_adapter import image_fingerprint

    def pixels(mode, color, size=(2, 1)):
        buffer = BytesIO()
        with Image.new(mode, size, color) as img:
            img.save(buffer, "PNG")
        return image_fingerprint(buffer.getvalue())

    rgb = pixels("RGB", (0, 0, 0))
    assert rgb == pixels("RGBA", (0, 0, 0, 255)) == pixels("L", 0) == pixels("P", 0)
    assert (
        len(
            {
                rgb,
                pixels("RGB", (0, 0, 0), (1, 2)),
                pixels("RGB", (1, 0, 0)),
                pixels("RGBA", (0, 0, 0, 254)),
            }
        )
        == 4
    )
