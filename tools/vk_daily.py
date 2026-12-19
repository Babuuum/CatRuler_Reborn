"""Opt-in runner for CatRuler (separate from the general queue)."""

import argparse
import asyncio
import json
import re
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from uuid import UUID

from fastapi import HTTPException
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.db.models.models import PlatformEnum
from app.core.logging import setup_logging
from app.core.services.generation.post_generator import PostGenerator
from app.core.services.posters.poster import Platform
from app.core.services.posters.vk_auth import load_grant
from app.core.services.posters.vk_id_refresh import renewable_photo_token
from app.core.services.posters.vk_logging import vk_event, vk_scope
from app.core.settings import get_settings
from app.repositories import channel_repo
from app.repositories.provider_account_billing_repo import (
    ProviderAccountBillingRepository,
)
from app.services.catruler_daily import (
    IMAGE_COUNT,
    MOSCOW,
    LocalModelDisabledError,
    RankedCandidate,
    cat_prompt,
    moscow_slot,
    publish_slot,
    slot_guid,
)
from app.services.catruler_model_priority import get_model_priorities
from app.services.catruler_workers_free import DAILY_PAIR, DailyWorkersFreePolicy
from app.services.model_availability_service import ensure_enabled
from app.services.model_usage import ModelUsage, record_availability_failure


async def run(slot: str, *, workers_free_trial_date=None) -> dict:
    settings = get_settings()
    try:
        guid = slot_guid(UUID(settings.CATRULER_DAILY_CHANNEL_ID), slot)
    except (ValueError, TypeError, AttributeError):
        guid = None
    with vk_scope(guid=guid):
        vk_event("job", "start")
        try:
            result = await _run(
                slot, settings, workers_free_trial_date=workers_free_trial_date
            )
        except Exception as exc:
            vk_event("job", "pipeline_failed", error_type=type(exc).__name__)
            raise
        vk_event("job", result["status"])
        return result


async def _run(slot: str, settings, *, workers_free_trial_date=None) -> dict:
    if not settings.CATRULER_DAILY_ENABLED:
        return {"status": "disabled"}
    remaining = 14 * 60
    if workers_free_trial_date is not None:
        if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", workers_free_trial_date):
            return {"status": "invalid_trial_date"}
        try:
            trial_day = date.fromisoformat(workers_free_trial_date)
        except ValueError:
            return {"status": "invalid_trial_date"}
        now = datetime.now(UTC)
        local = now.astimezone(MOSCOW)
        if trial_day != local.date() or slot != moscow_slot(now):
            return {"status": "outside_trial_schedule"}
        cutoff = local.replace(minute=0, second=0, microsecond=0) + timedelta(
            minutes=14
        )
        remaining = (cutoff - local).total_seconds()
    owner_id = UUID(settings.CATRULER_DAILY_OWNER_ID)
    channel_id = UUID(settings.CATRULER_DAILY_CHANNEL_ID)
    model = {
        "image": settings.CATRULER_DAILY_IMAGE_MODEL,
        "text": settings.CATRULER_DAILY_TEXT_MODEL,
    }
    if workers_free_trial_date is not None and model != DAILY_PAIR:
        return {"status": "model_configuration_required"}
    deadline = asyncio.get_running_loop().time() + remaining
    engine = create_async_engine(settings.database_url, pool_pre_ping=True)
    sessions = async_sessionmaker(engine, expire_on_commit=False)

    async def read_billing(account):
        async with sessions() as db:
            return await ProviderAccountBillingRepository(db).get("cloudflare", account)

    policy = None

    def generator_for(text, image):
        generator = PostGenerator(settings, text_model=text, image_model=image)
        generator.usage = ModelUsage(sessions)
        if policy is not None:
            generator._bind_daily_workers_free(policy)

        async def retry_admission(kind, key):
            async with sessions() as db:
                try:
                    await ensure_enabled(db, {kind: key})
                except HTTPException as exc:
                    await record_availability_failure(generator, {kind: key}, exc)
                    raise

        generator.retry_admission = retry_admission
        return generator

    async def ranked_admission(kind, key):
        async with sessions() as db:
            try:
                await ensure_enabled(db, {kind: key})
            except HTTPException as exc:
                if (
                    exc.status_code == 409
                    and isinstance(exc.detail, dict)
                    and exc.detail.get("code") == "model_disabled"
                ):
                    raise LocalModelDisabledError from None
                raise

    def pool_for(generator, kind, key):
        for image, registered, config in generator.selected_models():
            if registered == key and image == (kind == "image"):
                if (
                    config.provider == "cloudflare"
                    and config.account_id
                    and config.api_key
                ):
                    return "cloudflare"
                if config.provider == "open_router" and config.api_key:
                    return "open_router"
        return None

    try:
        if workers_free_trial_date is not None:
            try:
                policy = DailyWorkersFreePolicy(
                    settings.CLOUDFLARE_ACCOUNT_ID, read_billing
                )
            except ValueError:
                return {
                    "status": "workers_free_not_authorized",
                    "reason": "invalid_account",
                }
            evidence = await policy.evidence()
            if not evidence.allowed:
                return {
                    "status": "workers_free_not_authorized",
                    "reason": evidence.reason,
                }
            # Gate the exact configured pair before VK renewal or legacy use.
            worker = generator_for(model["text"], model["image"])
            for image, key, _ in worker.selected_models():
                status = await worker.provider_status(key, image=image)
                if not status.allowed:
                    return {
                        "status": "workers_free_not_authorized",
                        "reason": status.reason,
                    }
        vk_event("authorization", "dispatch")
        async with sessions() as db:
            channel = await channel_repo.get_by_id(db, channel_id)
            if (
                channel is None
                or channel.user_id != owner_id
                or not channel.is_active
                or channel.platform != PlatformEnum.vk
                or channel.vk_config is None
                or channel.vk_config.group_id != settings.CATRULER_DAILY_GROUP_ID
            ):
                return {"status": "channel_not_authorized"}
            if settings.VK_ID_REFRESH_ENABLED:
                if (
                    not settings.VK_ID_REFRESH_FILE
                    or Path(settings.VK_ID_REFRESH_FILE).resolve()
                    == Path(settings.VK_PHOTO_AUTH_FILE).resolve()
                ):
                    return {"status": "vk_authorization_required"}
                photo_token = await asyncio.to_thread(
                    renewable_photo_token,
                    settings.VK_ID_REFRESH_FILE,
                    channel_id,
                    channel.vk_config.group_id,
                    client_id=settings.VK_ID_REFRESH_CLIENT_ID,
                    redirect_uri=settings.VK_ID_REFRESH_REDIRECT_URI,
                    user_id=settings.VK_ID_REFRESH_USER_ID,
                )
            else:
                photo_token = load_grant(
                    settings.VK_PHOTO_AUTH_FILE,
                    channel_id,
                    channel.vk_config.group_id,
                    min_valid_seconds=15 * 60,
                )
            if not photo_token:
                return {"status": "vk_authorization_required"}
            vk_event("authorization", "finish")
            vk_event("model_preflight", "dispatch")
            priorities = (
                {"text": (), "image": ()}
                if policy is not None
                else await get_model_priorities(db, channel_id)
            )
            chains = {
                kind: priorities[kind] or ((key,) if key else ())
                for kind, key in model.items()
            }
            if not all(chains.values()):
                return {"status": "model_configuration_required"}
            if not any(priorities.values()):
                generator = (
                    worker
                    if policy is not None
                    else generator_for(model["text"], model["image"])
                )
                try:
                    await ensure_enabled(db, model)
                except HTTPException as exc:
                    await record_availability_failure(generator, model, exc)
                    raise
                ranked = None
            else:
                generator = None
                ranked = {}
                for kind, keys in chains.items():
                    candidates = []
                    for key in keys:
                        chosen = {name: values[0] for name, values in chains.items()}
                        chosen[kind] = key
                        instance = generator_for(chosen["text"], chosen["image"])
                        candidates.append(
                            RankedCandidate(
                                key, instance, pool_for(instance, kind, key)
                            )
                        )
                    ranked[kind] = tuple(candidates)
            vk_event("model_preflight", "finish")
            target = Platform(
                "vk",
                channel.vk_config.group_id,
                channel.vk_config.community_token,
                photo_token,
                vk_id_photo_api=settings.VK_ID_REFRESH_ENABLED,
            )
        return await publish_slot(
            slot,
            channel_id,
            Path(settings.CATRULER_DAILY_STATE_DIR),
            generator,
            target,
            ranked_chains=ranked,
            admit=ranked_admission,
            deadline=deadline,
            progress_redis_url=(
                settings.REDIS_URL
                if getattr(settings, "CATRULER_PROGRESS_REDIS_ENABLED", False) is True
                else None
            ),
            owner=owner_id,
            progress_profile=(
                f'{model["text"]}:{model["image"]}:' + policy.progress_identity()
                if policy is not None
                else f'{model["text"]}:{model["image"]}'
            ),
            **(
                {"publication_admission": policy.evidence} if policy is not None else {}
            ),
        )
    finally:
        await engine.dispose()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dry-run", action="store_true", help="No DB, credentials or network calls"
    )
    parser.add_argument("--owner-confirmed-workers-free", metavar="YYYY-MM-DD")
    args = parser.parse_args()
    slot = moscow_slot(datetime.now(UTC))
    try:
        if args.dry_run:
            result = {
                "status": "dry_run",
                "scheduled_slot": slot,
                "example_prompt": cat_prompt(slot or "preview"),
                "planned_images": IMAGE_COUNT,
            }
        elif slot is None:
            result = {"status": "outside_schedule"}
        else:
            setup_logging(stream=sys.stderr, json_output=True)
            result = asyncio.run(
                run(slot, workers_free_trial_date=args.owner_confirmed_workers_free)
                if args.owner_confirmed_workers_free is not None
                else run(slot)
            )
    except Exception as exc:
        # Never log parameter payloads or provider errors containing credentials.
        result = {"status": "pipeline_failed", "reason": type(exc).__name__}
    print(json.dumps(result, ensure_ascii=False))
    return (
        0
        if result["status"]
        in {
            "published",
            "dry_run",
            "disabled",
            "outside_schedule",
            "slot_already_claimed",
        }
        else 1
    )


if __name__ == "__main__":
    raise SystemExit(main())
