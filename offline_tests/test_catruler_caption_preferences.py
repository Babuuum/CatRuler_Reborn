import pytest
from cryptography.fernet import Fernet

from app.core.catruler_models import CATRULER_CAPTION_PREFERENCES
from app.core.generation_models import DEFAULT_TEXT_MODEL_KEY, TEXT_MODEL_KEYS
from app.core.services.generation.post_generator import PostGenerator
from app.core.settings import Settings


def test_daily_caption_defaults_and_explicit_override(monkeypatch):
    monkeypatch.delenv("CATRULER_DAILY_TEXT_MODEL", raising=False)
    monkeypatch.delenv("CATRULER_DAILY_ENABLED", raising=False)
    kwargs = {"_env_file": None, "ENCRYPTION_KEY": Fernet.generate_key().decode()}
    defaults = Settings(**kwargs)
    assert defaults.CATRULER_DAILY_TEXT_MODEL == "cf_glm_flash"
    assert defaults.CATRULER_DAILY_ENABLED is False
    monkeypatch.setenv("CATRULER_DAILY_TEXT_MODEL", "or_gemma4_free")
    assert Settings(**kwargs).CATRULER_DAILY_TEXT_MODEL == "or_gemma4_free"
    assert DEFAULT_TEXT_MODEL_KEY == "or_gemini"


@pytest.mark.asyncio
async def test_preference_order_is_not_provider_or_fallback_admission():
    first, second, third = CATRULER_CAPTION_PREFERENCES
    assert [entry.model for entry in (first, second, third)] == [
        "@cf/zai-org/glm-4.7-flash",
        "GigaChat-2",
        "z-ai/glm-5.3:free",
    ]
    assert third.registry_key is None
    assert third.model not in TEXT_MODEL_KEYS
    settings = Settings(
        _env_file=None,
        ENCRYPTION_KEY=Fernet.generate_key().decode(),
        GIGACHAT_AUTH_KEY="synthetic-not-real",
        GIGACHAT_OAUTH_SCOPE="GIGACHAT_API_PERS",
    )
    generator = PostGenerator(settings)
    assert not (await generator.provider_status(second.registry_key)).allowed
    assert not (await generator.provider_status(first.registry_key)).allowed
