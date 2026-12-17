"""CatRuler-only preferences; this metadata never grants provider admission."""

from typing import NamedTuple


class CaptionPreference(NamedTuple):
    provider: str
    model: str
    registry_key: str | None
    release_state: str


CATRULER_DEFAULT_TEXT_MODEL = "cf_glm_flash"
CATRULER_CAPTION_PREFERENCES = (
    CaptionPreference(
        "cloudflare",
        "@cf/zai-org/glm-4.7-flash",
        CATRULER_DEFAULT_TEXT_MODEL,
        "registered_requires_policy_admission",
    ),
    CaptionPreference(
        "gigachat",
        "GigaChat-2",
        "gigachat_2",
        "production_entitlement_unverified_no_pers",
    ),
    CaptionPreference(
        "open_router",
        "z-ai/glm-5.3:free",
        None,
        "not_registered_no_automatic_fallback",
    ),
)
