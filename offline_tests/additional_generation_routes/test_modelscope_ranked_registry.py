"""No database, no network: exact private profile and real decoder controls."""

from io import BytesIO

import pytest
from PIL import Image

from app.core.services.generation.credential_routes.modelscope_ranked import (
    CDN,
    PROFILE,
    RANKS,
    RankedModelScope,
)
from app.core.services.generation.credential_routes.modelscope_resume import (
    _decoded_image,
    _download_url,
)


def test_sealed_rank_registry():
    assert PROFILE == "modelscope_ai_ranked"
    assert RANKS == (
        "Qwen/Qwen-Image",
        "Qwen/Qwen-Image-2.1-Turbo",
        "Tongyi-MAI/Z-Image-Turbo",
    )
    assert RankedModelScope(None, None, None)._enabled is False


@pytest.mark.parametrize(
    "suffix", [".evil.invalid", ":444", "@evil.invalid", "/x#fragment"]
)
def test_cdn_rejects_hostile_authority(suffix):
    with pytest.raises(RuntimeError, match="unapproved_image_url"):
        _download_url("https://" + CDN + suffix + "/image", frozenset({CDN}))


def test_pixel_digest_ignores_lossless_encoding_and_checks_truncation():
    png, webp = BytesIO(), BytesIO()
    with Image.new("RGB", (4, 5), (10, 20, 30)) as image:
        image.save(png, "PNG")
        image.save(webp, "WEBP", lossless=True)
    identity = _decoded_image(png.getvalue(), "image/png", digest=True)
    assert identity and identity == _decoded_image(
        webp.getvalue(), "image/webp", digest=True
    )
    assert _decoded_image(png.getvalue()[:30], "image/png", digest=True) is None


def test_synthetic_terminal_contract_rejects_nonmock_before_wire():
    class NeverSend:
        pass

    route = RankedModelScope(
        None,
        None,
        None,
        fixture_ack_contract=True,
        fixture_terminal_contract=True,
        transport_factory=NeverSend,
    )
    with pytest.raises(RuntimeError, match="generation_not_authorized"):
        route._transport()
