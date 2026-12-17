import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, call
from uuid import uuid4

import pytest

from app.core.services.generation.post_generator import ProviderError
from app.core.services.generation.quota_denial import DefinitiveQuotaDeniedError
from app.services import catruler_daily as daily


def candidate(key, pool, images=()):
    gen = SimpleNamespace(
        supports_image_seed=True,
        provider_status=AsyncMock(
            return_value=SimpleNamespace(allowed=True, status="available")
        ),
        generate_image=AsyncMock(side_effect=images),
        generate_text=AsyncMock(return_value=("caption", key)),
    )
    return daily.RankedCandidate(key, gen, pool)


async def invoke(tmp_path, text, images, **kwargs):
    publish = AsyncMock(
        return_value=SimpleNamespace(
            unknown_outcome=False, success=True, post_id="1", post_url="https://vk.com"
        )
    )
    result = await daily.publish_slot(
        "20261217-12",
        uuid4(),
        tmp_path,
        None,
        SimpleNamespace(token="fixture", photo_token="fixture"),
        adapter_factory=lambda platform: SimpleNamespace(publish_gallery=publish),
        ranked_chains={"text": text, "image": images},
        admit=kwargs.pop("admit", AsyncMock()),
        **kwargs,
    )
    return result, publish


@pytest.mark.asyncio
async def test_third_rank_regenerates_whole_gallery_once(monkeypatch, tmp_path):
    monkeypatch.setattr(daily, "valid_vk_image", bool)
    text = candidate("caption", None)
    a = candidate(
        "a",
        "cloudflare",
        [(b"partial", "a"), DefinitiveQuotaDeniedError("pool", "cloudflare")],
    )
    b = candidate("b", "cloudflare")
    c = candidate("c", "independent", [(bytes([index]), "c") for index in range(1, 5)])
    result, publish = await invoke(tmp_path, (text,), (a, b, c))
    assert result["status"] == "published"
    assert publish.await_args.args[:2] == (
        "caption",
        (b"\x01", b"\x02", b"\x03", b"\x04"),
    )
    shared_prompt = daily.cat_prompt("20261217-12")
    text.generator.generate_text.assert_awaited_once_with(shared_prompt)
    seeds = daily.slot_image_seeds("20261217-12")
    assert len(set(seeds)) == 4
    calls = [call(shared_prompt, seed=seed) for seed in seeds]
    assert a.generator.generate_image.await_args_list == calls[:2]
    b.generator.generate_image.assert_not_awaited()
    assert c.generator.generate_image.await_args_list == calls


@pytest.mark.asyncio
async def test_third_rank_can_follow_two_definitive_model_caps(monkeypatch, tmp_path):
    monkeypatch.setattr(daily, "valid_vk_image", bool)
    text = candidate("caption", None)
    a = candidate("a", "shared", [DefinitiveQuotaDeniedError("model")])
    b = candidate("b", "shared", [DefinitiveQuotaDeniedError("model")])
    c = candidate("c", "shared", [(bytes([index]), "c") for index in range(1, 5)])
    result, publish = await invoke(tmp_path, (text,), (a, b, c))
    assert result["status"] == "published"
    publish.assert_awaited_once()
    a.generator.generate_image.assert_awaited_once()
    b.generator.generate_image.assert_awaited_once()


@pytest.mark.asyncio
async def test_generic_429_never_falls_through(tmp_path):
    a = candidate("a", "first", [ProviderError("test", "HTTP 429")])
    b = candidate("b", "independent")
    with pytest.raises(ProviderError):
        await invoke(tmp_path, (candidate("caption", None),), (a, b))
    b.generator.generate_image.assert_not_awaited()


@pytest.mark.asyncio
async def test_exhausted_shared_pool_excludes_unknown(tmp_path):
    a = candidate("a", "cloudflare", [DefinitiveQuotaDeniedError("pool", "cloudflare")])
    b = candidate("b", None)
    result, publish = await invoke(tmp_path, (candidate("caption", None),), (a, b))
    assert result["status"] == "ranked_routes_unavailable"
    b.generator.generate_image.assert_not_awaited()
    publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_deadline_is_whole_slot_not_per_candidate(tmp_path):
    async def stalled(*args, **kwargs):
        await asyncio.sleep(10)

    a = candidate("a", "first")
    a.generator.generate_image.side_effect = stalled
    b = candidate("b", "independent")
    result, publish = await invoke(
        tmp_path,
        (candidate("caption", None),),
        (a, b),
        deadline=asyncio.get_running_loop().time() + 0.02,
    )
    assert result["status"] == "generation_deadline_reached"
    b.generator.generate_image.assert_not_awaited()
    publish.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("caption", [None, "", "   ", "x" * 401])
async def test_missing_caption_never_spends_on_images_or_posts(tmp_path, caption):
    primary = candidate("primary", "cloudflare")
    primary.generator.generate_text.return_value = (caption, "primary")
    fallback = candidate("fallback", "independent")
    image = candidate("image", "cloudflare")

    result, publish = await invoke(tmp_path, (primary, fallback), (image,))

    assert result["status"] == "invalid_caption"
    fallback.generator.generate_text.assert_not_awaited()
    image.generator.generate_image.assert_not_awaited()
    publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_caption_timeout_never_switches_after_unknown_result(tmp_path):
    async def stalled(*args, **kwargs):
        await asyncio.sleep(10)

    primary = candidate("primary", "cloudflare")
    primary.generator.generate_text.side_effect = stalled
    fallback = candidate("fallback", "independent")
    image = candidate("image", "cloudflare")

    result, publish = await invoke(
        tmp_path,
        (primary, fallback),
        (image,),
        deadline=asyncio.get_running_loop().time() + 0.02,
    )

    assert result["status"] == "generation_deadline_reached"
    fallback.generator.generate_text.assert_not_awaited()
    image.generator.generate_image.assert_not_awaited()
    publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_db_disable_between_images_discards_partial(monkeypatch, tmp_path):
    monkeypatch.setattr(daily, "valid_vk_image", bool)
    a = candidate("a", "first", [(b"partial", "a")])
    b = candidate("b", "second", [(bytes([index]), "b") for index in range(1, 5)])

    async def admit(kind, key):
        if kind == "image" and key == "a" and a.generator.generate_image.await_count:
            raise daily.LocalModelDisabledError

    result, publish = await invoke(
        tmp_path, (candidate("caption", None),), (a, b), admit=admit
    )
    assert result["status"] == "published"
    assert publish.await_args.args[1] == (b"\x01", b"\x02", b"\x03", b"\x04")
    a.generator.generate_image.assert_awaited_once()


@pytest.mark.asyncio
async def test_text_cap_excludes_same_pool_for_images(monkeypatch, tmp_path):
    monkeypatch.setattr(daily, "valid_vk_image", bool)
    text_a = candidate("caption", "cloudflare")
    text_a.generator.generate_text.side_effect = DefinitiveQuotaDeniedError(
        "pool", "cloudflare"
    )
    text_b = candidate("caption", "independent")
    img_a = candidate("a", "cloudflare")
    img_b = candidate(
        "b", "independent", [(bytes([index]), "b") for index in range(1, 5)]
    )
    result, publish = await invoke(tmp_path, (text_a, text_b), (img_a, img_b))
    assert result["status"] == "published"
    img_a.generator.generate_image.assert_not_awaited()
    publish.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "reason"),
    [
        ("unknown", "verification_failed"),
        ("stale", "metadata_freshness_unverified"),
        ("unknown", "invalid_counter"),
    ],
)
async def test_uncertain_preflight_stops_without_substituting(tmp_path, status, reason):
    a = candidate("a", "first")
    a.generator.provider_status.return_value = SimpleNamespace(
        allowed=False, status=status, reason=reason
    )
    b = candidate("b", "second")
    result, publish = await invoke(tmp_path, (candidate("caption", None),), (a, b))
    assert result["status"] == "ranked_route_verification_unknown"
    b.generator.provider_status.assert_not_awaited()
    publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_uncertain_dispatch_policy_stops_without_substituting(tmp_path):
    a = candidate("a", "first")
    a.generator.generate_image.side_effect = daily.FreeOnlyDenied(
        "first",
        SimpleNamespace(allowed=False, status="unknown", reason="verification_failed"),
    )
    b = candidate("b", "second")
    result, publish = await invoke(tmp_path, (candidate("caption", None),), (a, b))
    assert result["status"] == "ranked_route_verification_unknown"
    b.generator.provider_status.assert_not_awaited()
    publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_exhaustion_without_exact_zero_is_uncertain(tmp_path):
    a = candidate("a", "first")
    a.generator.provider_status.return_value = SimpleNamespace(
        allowed=False, status="exhausted", reason="free_request_limit", remaining=None
    )
    b = candidate("b", "second")
    result, publish = await invoke(tmp_path, (candidate("caption", None),), (a, b))
    assert result["status"] == "ranked_route_verification_unknown"
    b.generator.provider_status.assert_not_awaited()
    publish.assert_not_awaited()
