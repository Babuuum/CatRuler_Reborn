"""Provider identity is part of route identity, even for identical weights."""

from dataclasses import dataclass
from types import MappingProxyType

MAX_IMAGE_SEED = (1 << 31) - 1


@dataclass(frozen=True)
class Route:
    key: str
    provider: str
    model: str
    modality: str
    contract: str
    enabled: bool = True
    supports_seed: bool = False

    @property
    def quota_scope(self) -> str:
        return "cloudflare-account" if self.provider == "cloudflare" else "unknown"

    @property
    def admission(self) -> str:
        return "trusted-server-policy-required"


ROUTES = MappingProxyType(
    {
        route.key: route
        for route in (
            Route(
                "cf_flux_klein",
                "cloudflare",
                "@cf/black-forest-labs/flux-2-klein-4b",
                "image",
                "multipart-base64",
                supports_seed=True,
            ),
            Route(
                "cf_flux_schnell",
                "cloudflare",
                "@cf/black-forest-labs/flux-1-schnell",
                "image",
                "json-base64",
                supports_seed=True,
            ),
            Route(
                "cf_glm_flash",
                "cloudflare",
                "@cf/zai-org/glm-4.7-flash",
                "text",
                "messages-response",
            ),
            Route(
                "zveno_gemma4",
                "zveno",
                "google/gemma-4-26b-a4b-it:free",
                "text",
                "chat-completions",
            ),
            Route(
                "kandinsky_k6",
                "kandinsky",
                "k6-image-t2i",
                "image",
                "tasks-status-decoder-required",
            ),
            Route(
                "fusionbrain_legacy",
                "fusionbrain",
                "historical-unverified",
                "image",
                "unimplemented",
                False,
            ),
        )
    }
)
