from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import UUID, uuid4

from fastapi import HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.generation_models import (
    DEFAULT_IMAGE_MODEL_KEY,
    DEFAULT_TEXT_MODEL_KEY,
    is_valid_image_model_key,
    is_valid_text_model_key,
)
from app.core.limits import get_daily_generation_limit
from app.core.logger import get_logger
from app.core.services import storage
from app.core.services.generation.post_generator import (
    FreeOnlyDenied,
    PostGenerator,
    ProviderError,
    build_image_registry,
    build_text_registry,
)
from app.core.services.generation.quota_visibility import QuotaObservation
from app.core.settings import get_settings
from app.repositories import asset_repo, channel_repo, quota_reservation_repo, user_repo
from app.repositories.model_usage_repo import ModelRoute
from app.schemas.generate import (
    FreeOnlyFailure,
    GenerateImageResponse,
    GenerateTextImageResponse,
    GenerateTextResponse,
    ProviderStatus,
    ProviderStatusResponse,
)
from app.services import model_availability_service
from app.services.model_usage import Blocker, ModelUsage, record_availability_failure

logger = get_logger(__name__)
_RESERVATION_TTL = timedelta(minutes=15)


async def _reserve_generation(
    db: AsyncSession,
    user_id: UUID,
    *,
    text_units: int,
    image_units: int,
) -> UUID:
    user = await user_repo.get_by_id(db, user_id)
    if user is None:
        raise HTTPException(status_code=404, detail="User not found")

    now = datetime.now(UTC).replace(tzinfo=None)
    operation_id = uuid4()
    try:
        await quota_reservation_repo.reserve_generation(
            db,
            user_id=user_id,
            operation_id=operation_id,
            day_utc=now.date(),
            limit=get_daily_generation_limit(user.plan, user.extended_free),
            text_units=text_units,
            image_units=image_units,
            expires_at=now + _RESERVATION_TTL,
            now=now,
        )
        await db.commit()
    except quota_reservation_repo.QuotaExceededError as exc:
        await db.rollback()
        raise HTTPException(
            status_code=403,
            detail=f"Daily generation limit reached for your plan ({get_daily_generation_limit(user.plan, user.extended_free)} per day)",
        ) from exc
    except Exception:
        await db.rollback()
        raise
    return operation_id


async def _finalize_generation(
    db: AsyncSession, operation_id: UUID, *, consumed: bool
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
    try:
        if consumed:
            await quota_reservation_repo.finalize_consumed(db, operation_id, now)
        else:
            await quota_reservation_repo.finalize_released(db, operation_id, now)
        await db.commit()
    except Exception:
        await db.rollback()
        raise


async def _ensure_channel_access(
    db: AsyncSession,
    user_id: UUID,
    channel_id: UUID | None,
) -> None:
    if channel_id is None:
        raise HTTPException(status_code=422, detail="Channel is required")

    channel = await channel_repo.get_by_id(db, channel_id)
    if channel is None:
        raise HTTPException(status_code=404, detail="Channel not found")
    if channel.user_id != user_id:
        raise HTTPException(status_code=403, detail="Forbidden")
    if not channel.is_active:
        raise HTTPException(status_code=409, detail="Channel is inactive")


async def _build_generator(
    db: AsyncSession,
    user_id: UUID,
    kinds: tuple[str, ...] = ("text", "image"),
) -> PostGenerator:
    user = await user_repo.get_by_id(db, user_id)
    if user is None:
        raise HTTPException(status_code=404, detail="User not found")

    text_model_key = getattr(user, "text_model_key", DEFAULT_TEXT_MODEL_KEY)
    if not is_valid_text_model_key(text_model_key):
        raise HTTPException(
            status_code=422,
            detail={"code": "invalid_model_selection", "kind": "text"},
        )

    image_model_key = getattr(user, "image_model_key", DEFAULT_IMAGE_MODEL_KEY)
    if not is_valid_image_model_key(image_model_key):
        raise HTTPException(
            status_code=422,
            detail={"code": "invalid_model_selection", "kind": "image"},
        )

    keys = {"text": text_model_key, "image": image_model_key}
    models = {kind: keys[kind] for kind in kinds}
    try:
        await model_availability_service.ensure_enabled(db, models)
    except HTTPException as exc:
        await _record_initial_availability_failure(db, models, exc)
        raise

    generator = PostGenerator(
        get_settings(), text_model=text_model_key, image_model=image_model_key
    )
    usage = ModelUsage.from_session(db)
    if usage is not None:
        generator.usage = usage

    async def retry_admission(kind, key):
        await ensure_generation_models(db, generator, {kind: key})

    generator.retry_admission = retry_admission
    return generator


async def _record_initial_availability_failure(db, models, exc):
    """Reuse the blocker taxonomy without constructing a generator on denial."""
    settings = SimpleNamespace(
        OPEN_ROUTER_API_KEY="", HUGGING_FACE_API_KEY="", POLLEN_API_KEY=""
    )

    async def record_blocker(reason, *, key, image=False):
        kind = "image" if image else "text"
        builder = build_image_registry if image else build_text_registry
        config = builder(settings).get(key)
        if config is not None:
            await usage.blocked(
                ModelRoute(kind, key, config.provider, config.model), reason
            )

    try:
        usage = ModelUsage.from_session(db)
        if usage is None:
            return
        await record_availability_failure(
            SimpleNamespace(usage=usage, record_blocker=record_blocker), models, exc
        )
    except Exception:
        # Diagnostic failure must not mask the original fail-closed response.
        logger.warning("model_availability_analytics_unavailable")


async def ensure_generation_models(db, generator, models):
    try:
        await model_availability_service.ensure_enabled(db, models)
    except HTTPException as exc:
        await record_availability_failure(generator, models, exc)
        raise


async def reserve_with_analytics(db, user_id, generator, *, text_units, image_units):
    try:
        return await _reserve_generation(
            db, user_id, text_units=text_units, image_units=image_units
        )
    except HTTPException as exc:
        if exc.status_code == 403 and isinstance(
            getattr(generator, "usage", None), ModelUsage
        ):
            reason = (
                Blocker.PLAN_DAILY_LIMIT_PAIR
                if text_units and image_units
                else Blocker.PLAN_DAILY_LIMIT
            )
            for image, key, _ in generator.selected_models():
                units = image_units if image else text_units
                if units:
                    await generator.record_blocker(reason, key=key, image=image)
        raise


def _ensure_storage_configured() -> None:
    settings = get_settings()
    if (
        not settings.YANDEX_ACCESS_KEY
        or not settings.YANDEX_SECRET_KEY
        or not settings.YANDEX_BUCKET_NAME
    ):
        raise HTTPException(status_code=503, detail="Storage not configured")


async def _upload_generated_image(user_id: UUID, image_bytes: bytes) -> str:
    _ensure_storage_configured()

    key = f"generated/{user_id}/{uuid4()}.jpg"
    try:
        await storage.upload_image(key, image_bytes)
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Image upload failed") from exc

    return key


async def _create_generated_asset(
    db: AsyncSession, user_id: UUID, object_key: str
) -> UUID:
    asset = await asset_repo.create(db, user_id, object_key)
    await db.commit()
    return asset.id


async def generate_text(
    db: AsyncSession,
    user_id: UUID,
    prompt: str,
    channel_id: UUID | None = None,
) -> GenerateTextResponse:
    await _ensure_channel_access(db, user_id, channel_id)
    generator = await _build_generator(db, user_id, kinds=("text",))
    operation_id = await reserve_with_analytics(
        db, user_id, generator, text_units=1, image_units=0
    )
    try:
        text, provider_used = await generator.generate_text(prompt)
    except FreeOnlyDenied as exc:
        await _finalize_generation(db, operation_id, consumed=False)
        raise HTTPException(
            status_code=503,
            detail=FreeOnlyFailure(
                provider=exc.provider,
                status=exc.status.public().status,
                reason=exc.status.public().reason,
            ).model_dump(mode="json"),
        ) from exc
    except ProviderError as exc:
        await _finalize_generation(db, operation_id, consumed=False)
        raise HTTPException(
            status_code=503,
            detail="All generation providers failed. Try again later.",
        ) from exc
    except Exception:
        await _finalize_generation(db, operation_id, consumed=False)
        raise

    await _finalize_generation(db, operation_id, consumed=True)
    logger.info(
        "text_generated",
        user_id=str(user_id),
        provider=provider_used,
        prompt_length=len(prompt),
    )
    return GenerateTextResponse(
        operation_id=operation_id,
        text=text,
        provider_used=provider_used,
    )


async def generate_image(
    db: AsyncSession,
    user_id: UUID,
    prompt: str,
    channel_id: UUID | None = None,
) -> GenerateImageResponse:
    await _ensure_channel_access(db, user_id, channel_id)
    generator = await _build_generator(db, user_id, kinds=("image",))
    operation_id = await reserve_with_analytics(
        db, user_id, generator, text_units=0, image_units=1
    )
    try:
        image_bytes, provider_used = await generator.generate_image(prompt)
    except FreeOnlyDenied as exc:
        await _finalize_generation(db, operation_id, consumed=False)
        raise HTTPException(
            status_code=503,
            detail=FreeOnlyFailure(
                provider=exc.provider,
                status=exc.status.public().status,
                reason=exc.status.public().reason,
            ).model_dump(mode="json"),
        ) from exc
    except ProviderError as exc:
        await _finalize_generation(db, operation_id, consumed=False)
        raise HTTPException(
            status_code=503,
            detail="All generation providers failed. Try again later.",
        ) from exc
    except Exception:
        await _finalize_generation(db, operation_id, consumed=False)
        raise
    try:
        image_key = await _upload_generated_image(user_id, image_bytes)
    except Exception:
        await _finalize_generation(db, operation_id, consumed=False)
        raise

    try:
        asset_id = await _create_generated_asset(db, user_id, image_key)
        await _finalize_generation(db, operation_id, consumed=True)
    except Exception:
        await _finalize_generation(db, operation_id, consumed=False)
        raise
    logger.info(
        "image_generated",
        user_id=str(user_id),
        provider=provider_used,
        prompt_length=len(prompt),
    )
    return GenerateImageResponse(
        operation_id=operation_id,
        asset_id=asset_id,
        provider_used=provider_used,
    )


async def generate_text_image(
    db: AsyncSession,
    user_id: UUID,
    text_prompt: str,
    image_prompt: str,
    channel_id: UUID | None = None,
) -> GenerateTextImageResponse:
    await _ensure_channel_access(db, user_id, channel_id)
    generator = await _build_generator(db, user_id, kinds=("text", "image"))
    operation_id = await reserve_with_analytics(
        db, user_id, generator, text_units=1, image_units=1
    )
    try:
        await generator.preflight_pair()
        text, provider_used_text = await generator.generate_text(text_prompt)
        # Re-read the exact captured image selection, not a possibly changed preference.
        image_key = next(key for image, key, _ in generator.selected_models() if image)
        await ensure_generation_models(db, generator, {"image": image_key})
        image_bytes, provider_used_image = await generator.generate_image(image_prompt)
    except HTTPException:
        try:
            await _finalize_generation(db, operation_id, consumed=False)
        except Exception:
            # Preserve the safe policy response during a DB outage. The existing
            # reservation TTL bounds recovery; never expose raw DB diagnostics.
            logger.error(
                "model_availability_quota_release_failed",
                user_id=str(user_id),
                operation_id=str(operation_id),
            )
        raise
    except FreeOnlyDenied as exc:
        await _finalize_generation(db, operation_id, consumed=False)
        raise HTTPException(
            status_code=503,
            detail=FreeOnlyFailure(
                provider=exc.provider,
                status=exc.status.public().status,
                reason=exc.status.public().reason,
            ).model_dump(mode="json"),
        ) from exc
    except ProviderError as exc:
        await _finalize_generation(db, operation_id, consumed=False)
        raise HTTPException(
            status_code=503,
            detail="All generation providers failed. Try again later.",
        ) from exc
    except Exception:
        await _finalize_generation(db, operation_id, consumed=False)
        raise
    try:
        image_key = await _upload_generated_image(user_id, image_bytes)
    except Exception:
        await _finalize_generation(db, operation_id, consumed=False)
        raise

    try:
        asset_id = await _create_generated_asset(db, user_id, image_key)
        await _finalize_generation(db, operation_id, consumed=True)
    except Exception:
        await _finalize_generation(db, operation_id, consumed=False)
        raise

    logger.info(
        "text_image_generated",
        user_id=str(user_id),
        provider_text=provider_used_text,
        provider_image=provider_used_image,
        text_prompt_length=len(text_prompt),
        image_prompt_length=len(image_prompt),
    )

    return GenerateTextImageResponse(
        operation_id=operation_id,
        text=text,
        asset_id=asset_id,
        provider_used_text=provider_used_text,
        provider_used_image=provider_used_image,
    )


async def provider_status(db: AsyncSession, user_id: UUID) -> ProviderStatusResponse:
    # Authentication identifies the caller; preferences do not control the catalog.
    if await user_repo.get_by_id(db, user_id) is None:
        raise HTTPException(status_code=404, detail="User not found")
    catalog = await model_availability_service.get_catalog(db)
    settings = SimpleNamespace(
        OPEN_ROUTER_API_KEY="", HUGGING_FACE_API_KEY="", POLLEN_API_KEY=""
    )
    models = []
    for kind, registry in (
        ("text", build_text_registry(settings)),
        ("image", build_image_registry(settings)),
    ):
        for key, config in registry.items():
            disabled = key not in catalog[f"{kind}_model_keys"]
            models.append(
                ProviderStatus(
                    model_key=key,
                    model=config.model,
                    provider=config.provider,
                    kind=kind,
                    status="blocked" if disabled else "unknown",
                    eligible=False,
                    billing_authorization="DENIED" if disabled else "UNKNOWN",
                    quota=QuotaObservation(
                        reason=(
                            "model_disabled"
                            if disabled
                            else "shared_counters_restricted"
                        ),
                        access="restricted",
                    ),
                    reason=(
                        "model_disabled"
                        if disabled
                        else "zero_cap_live_readiness_unverified"
                    ),
                )
            )
    return ProviderStatusResponse(models=models)
