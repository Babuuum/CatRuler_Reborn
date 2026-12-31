"""Private provider code must never join the normal route/CaptionFallback registry."""

import ast
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.core.generation_models import (
    DEFAULT_IMAGE_MODEL_KEY,
    DEFAULT_TEXT_MODEL_KEY,
    IMAGE_MODEL_KEYS,
    TEXT_MODEL_KEYS,
)
from app.core.services.generation.credential_routes.expansion import EXPERIMENTS
from app.core.services.generation.credential_routes.modelscope_ranked import (
    PROFILE,
    RANKS,
    RankedModelScope,
)
from app.core.services.generation.credential_routes.text import CredentialRouteError
from app.core.services.generation.post_generator import PostGenerator
from app.publication_queue.caption_fallback import GIGA_SCOPES
from app.publication_queue.caption_fallback import RANKS as CAPTION_RANKS


def settings():
    return SimpleNamespace(
        OPEN_ROUTER_API_KEY="synthetic-only",
        HUGGING_FACE_API_KEY="synthetic-only",
        POLLEN_API_KEY="synthetic-only",
    )


def test_dormant_profile_not_in_public_registry_or_caption_fallback():
    generator = PostGenerator(settings())
    entries = list(generator.registered_models())
    assert PROFILE not in IMAGE_MODEL_KEYS
    assert PROFILE not in TEXT_MODEL_KEYS
    assert all(key != PROFILE for _, key, _ in entries)
    assert all(config.provider != "modelscope" for _, _, config in entries)
    assert tuple(key for _, key, _ in generator.selected_models()) == (
        DEFAULT_TEXT_MODEL_KEY,
        DEFAULT_IMAGE_MODEL_KEY,
    )
    assert CAPTION_RANKS == (
        ("cf_glm_flash", "cloudflare", "@cf/zai-org/glm-4.7-flash"),
        ("gigachat_2", "gigachat", "GigaChat-2"),
        ("or_glm53_free", "open_router", "z-ai/glm-5.3:free"),
    )
    assert GIGA_SCOPES == {"GIGACHAT_API_B2B", "GIGACHAT_API_CORP"}
    assert RANKS == (
        "Qwen/Qwen-Image",
        "Qwen/Qwen-Image-2.1-Turbo",
        "Tongyi-MAI/Z-Image-Turbo",
    )
    assert all(
        route.private_only and not route.enabled_by_default
        for route in EXPERIMENTS.values()
    )


@pytest.mark.asyncio
async def test_public_model_selection_cannot_activate_ranked_profile(monkeypatch):
    generator = PostGenerator(settings(), image_model=PROFILE)

    def never_client():
        raise AssertionError("provider transport must not be constructed")

    monkeypatch.setattr(generator, "_make_client", never_client)
    with pytest.raises(KeyError):
        await generator.generate_image("synthetic cat")


@pytest.mark.asyncio
async def test_explicit_ranked_method_requires_exact_enabled_provider(monkeypatch):
    generator = PostGenerator(settings())

    def never_client():
        raise AssertionError("provider transport must not be constructed")

    monkeypatch.setattr(generator, "_make_client", never_client)
    initial = generator.selected_models()
    with pytest.raises(CredentialRouteError, match="generation_not_authorized"):
        await generator.generate_ranked_images(
            "synthetic cat", dispatch=None, provider=object()
        )
    dormant = RankedModelScope(None, None, None)
    with pytest.raises(CredentialRouteError, match="generation_not_authorized"):
        await generator.generate_ranked_images(
            "synthetic cat", dispatch=None, provider=dormant
        )
    assert initial == generator.selected_models()


def test_stock_module_has_no_eager_dormant_imports():
    # The only legal runtime import is inside the explicit private method.
    source = Path("app/core/services/generation/post_generator.py").read_text()
    tree = ast.parse(source)
    dormant = ("modelscope", ".expansion", ".observation")
    for node in tree.body:
        if (
            isinstance(node, ast.If)
            and isinstance(node.test, ast.Name)
            and node.test.id == "TYPE_CHECKING"
        ):
            assert not node.orelse
            continue
        if isinstance(node, ast.ClassDef):
            for member in node.body:
                if (
                    isinstance(member, ast.AsyncFunctionDef)
                    and member.name == "generate_ranked_images"
                ):
                    continue
                assert not any(
                    isinstance(x, ast.ImportFrom)
                    and any(k in (x.module or "") for k in dormant)
                    for x in ast.walk(member)
                )
        else:
            assert not any(
                isinstance(x, ast.ImportFrom)
                and any(k in (x.module or "") for k in dormant)
                for x in ast.walk(node)
            )
