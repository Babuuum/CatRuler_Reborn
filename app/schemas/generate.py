from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel

from app.core.services.generation.quota_visibility import QuotaObservation


class GenerateTextRequest(BaseModel):
    prompt: str
    channel_id: UUID


class GenerateImageRequest(BaseModel):
    prompt: str
    channel_id: UUID


class GenerateTextResponse(BaseModel):
    operation_id: UUID
    text: str
    provider_used: str


class GenerateImageResponse(BaseModel):
    operation_id: UUID
    asset_id: UUID
    provider_used: str


class GenerateTextImageRequest(BaseModel):
    text_prompt: str
    image_prompt: str
    channel_id: UUID


class GenerateTextImageResponse(BaseModel):
    operation_id: UUID
    text: str
    asset_id: UUID
    provider_used_text: str
    provider_used_image: str


ProviderState = Literal[
    "available", "unsupported", "blocked", "unknown", "stale", "exhausted"
]
ProviderReason = Literal[
    "model_disabled",
    "no_verified_zero_cost_policy",
    "potential_billing",
    "missing_credential",
    "metadata_freshness_unverified",
    "credential_not_hard_zero",
    "invalid_counter",
    "check_expired",
    "free_request_limit",
    "model_not_zero_cost",
    "zero_cap_live_readiness_unverified",
    "verification_failed",
]


class ProviderStatus(BaseModel):
    model_key: str
    model: str
    provider: Literal[
        "open_router",
        "hugging_face",
        "hugging_face_spaces",
        "pollen",
        "cloudflare",
        "kandinsky",
        "zveno",
        "gemini",
        "gigachat",
    ]
    kind: Literal["text", "image"]
    status: ProviderState
    billing_authorization: Literal["AUTHORIZED", "DENIED", "UNKNOWN"] = "UNKNOWN"
    quota: QuotaObservation
    eligible: bool
    remaining: int | None = None
    reset_at: datetime | None = None
    reason: ProviderReason
    quota_access: Literal["restricted"] = "restricted"


class ProviderStatusResponse(BaseModel):
    models: list[ProviderStatus]


class FreeOnlyFailure(BaseModel):
    code: Literal["free_only_denied"] = "free_only_denied"
    provider: Literal[
        "open_router",
        "hugging_face",
        "hugging_face_spaces",
        "pollen",
        "cloudflare",
        "kandinsky",
        "zveno",
        "gemini",
        "gigachat",
    ]
    status: ProviderState
    reason: ProviderReason
    quota_access: Literal["restricted"] = "restricted"
