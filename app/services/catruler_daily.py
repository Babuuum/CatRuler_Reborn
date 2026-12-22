"""One-host, opt-in CatRuler schedule and a single gallery per Moscow slot."""

import asyncio
import hashlib
import itertools
import os
import random
import re
import stat
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from uuid import UUID
from zoneinfo import ZoneInfo

from app.core.services.generation.post_generator import FreeOnlyDenied
from app.core.services.generation.provider_foundation.routes import MAX_IMAGE_SEED
from app.core.services.generation.quota_denial import DefinitiveQuotaDeniedError
from app.core.services.posters.poster import Platform, VKAdapter, valid_vk_image
from app.core.services.posters.vk_logging import vk_event, vk_scope
from app.services.catruler_progress import GalleryProgress, progress_lock
from app.services.catruler_prompts import ROLES, STYLES, render_cat_prompt

MOSCOW = ZoneInfo("Europe/Moscow")
HOURS = (12, 16, 20)
IMAGE_COUNT = 4


def moscow_slot(now: datetime) -> str | None:
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("An aware timestamp is required")
    local = now.astimezone(MOSCOW)
    if local.hour not in HOURS or local.minute >= 5:
        return None
    return local.strftime("%Y%m%d-%H")


def _slot_role_style(slot: str) -> tuple[str, str]:
    # Choose one stable role and style per slot, not a new prompt per modality.
    seed = int.from_bytes(hashlib.sha256(slot.encode()).digest()[:8], "big")
    return random.Random(seed).choice(tuple(itertools.product(ROLES, STYLES)))


def cat_prompt(slot: str) -> str:
    role, style = _slot_role_style(slot)
    return (
        render_cat_prompt(role, style)
        + " Если ответ текстовый, дай только одну короткую подпись на русском, "
        "без ссылок, разметки и пояснений."
    )


def cat_caption_prompt(slot: str) -> str:
    role, style = _slot_role_style(slot)
    return (
        f"Герой: кот. Роль: {role}. Художественный стиль: {style}. "
        "Напиши подпись к картинке на русском: одна строка, одно предложение, "
        "не больше 120 символов вместе с пробелами и знаком в конце. "
        "Без кавычек вокруг ответа, ссылок, разметки, эмодзи и пояснений. "
        "Заверши точкой, вопросительным или восклицательным знаком."
    )


def slot_image_seeds(slot: str) -> tuple[int, ...]:
    seed = int.from_bytes(
        hashlib.sha256(f"catruler:image:{slot}".encode()).digest()[:8], "big"
    )
    return tuple(random.Random(seed).sample(range(1, MAX_IMAGE_SEED + 1), IMAGE_COUNT))


async def _generate_slot_image(generator, prompt, seed, index=None):
    with vk_scope(frame=index + 1 if index is not None else None):
        vk_event("generation", "dispatch", asset="frame")
        try:
            if getattr(generator, "supports_image_seed", False) is True:
                result = await generator.generate_image(prompt, seed=seed)
            else:
                result = await generator.generate_image(prompt)
        except Exception as exc:
            vk_event(
                "generation",
                "pipeline_failed",
                asset="frame",
                error_type=type(exc).__name__,
            )
            raise
        vk_event("generation", "finish", asset="frame")
        return result


async def _generate_slot_caption(generator, prompt):
    vk_event("generation", "dispatch", asset="caption")
    try:
        result = await generator.generate_text(prompt)
    except Exception as exc:
        vk_event(
            "generation",
            "pipeline_failed",
            asset="caption",
            error_type=type(exc).__name__,
        )
        raise
    vk_event("generation", "finish", asset="caption")
    return result


def slot_guid(channel: UUID, slot: str) -> str:
    return hashlib.sha256(f"catruler:{channel}:{slot}".encode()).hexdigest()[:32]


def claim_slot(directory: Path, guid: str) -> bool:
    if not directory.is_absolute() or not re.fullmatch(r"[a-f0-9]{32}", guid):
        raise ValueError("An absolute persistent state directory is required")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = directory.lstat()
    if (
        not stat.S_ISDIR(info.st_mode)
        or info.st_uid != os.getuid()
        or info.st_mode & 0o077
    ):
        raise ValueError(
            "The state directory must be owned by the operator and private"
        )
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        try:
            marker = os.open(
                f"{guid}.claimed",
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                0o600,
                dir_fd=fd,
            )
        except FileExistsError:
            return False
        os.close(marker)
        os.fsync(fd)
        return True
    finally:
        os.close(fd)


class LocalModelDisabledError(Exception):
    """The database explicitly declined this selected model; no dispatch."""


@dataclass(frozen=True)
class RankedCandidate:
    key: str
    generator: object
    # Set only by trusted server code after proving the independent quota pool.
    pool: str | None = None


class RankedUnavailableError(Exception):
    """No authorized ranked route remains."""


class RankedVerificationError(Exception):
    """Metadata or policy response could not establish a safe refusal."""


_PROVEN_LOCAL_DENIALS = {
    ("unsupported", "no_verified_zero_cost_policy"),
    ("blocked", "potential_billing"),
    ("unknown", "missing_credential"),
    ("unknown", "credential_invalid"),
    ("unknown", "account_identifier_required"),
    ("unknown", "verified_contract_and_decoder_missing"),
    ("unknown", "no_verified_zero_cost_policy"),
    ("blocked", "credential_not_hard_zero"),
    ("blocked", "model_not_zero_cost"),
    ("unknown", "zero_cap_live_readiness_unverified"),
}


class GenerationUnresolvedError(Exception):
    """The provider was already called, but no recoverable result is present."""

    def __init__(self, kind, frame=None):
        self.kind = kind
        self.frame = frame


def _claim_generation(progress, operation, kind, frame=None):
    if progress is not None and not progress.claim_generation(operation):
        raise GenerationUnresolvedError(kind, frame)


async def _ranked_content(chains, admit, prompt, seeds, progress=None):
    if progress is not None:
        # A later preflight denial for a candidate is not evidence that an
        # earlier ambiguous dispatch was unaccepted. Audit all markers first.
        if await progress.text("caption") is None:
            for candidate in chains["text"]:
                if progress.generation_started(f"ranked:text:{candidate.key}"):
                    raise GenerationUnresolvedError("caption")
        for candidate in chains["image"]:
            for index in range(len(seeds)):
                if progress.generation_started(f"ranked:image:{candidate.key}:{index}"):
                    image = await progress.image(index, candidate.key)
                    if not valid_vk_image(image):
                        raise GenerationUnresolvedError("image", index + 1)

    blocked_pools = set()

    def pool_allowed(candidate):
        return not blocked_pools or (
            candidate.pool is not None and candidate.pool not in blocked_pools
        )

    def classify_local(status, candidate):
        if status.allowed:
            return
        if status.status == "exhausted" and status.reason == "free_request_limit":
            if (
                candidate.pool is None
                or not isinstance(status.remaining, int)
                or isinstance(status.remaining, bool)
                or status.remaining != 0
            ):
                raise RankedVerificationError
            blocked_pools.add(candidate.pool)
        elif (status.status, status.reason) not in _PROVEN_LOCAL_DENIALS:
            raise RankedVerificationError

    async def preflight(kind, candidate):
        if not pool_allowed(candidate):
            return False
        try:
            await admit(kind, candidate.key)
        except LocalModelDisabledError:
            return False
        asset = "frame" if kind == "image" else "caption"
        vk_event("model_preflight", "dispatch", asset=asset)
        status = await candidate.generator.provider_status(
            candidate.key, image=kind == "image"
        )
        vk_event(
            "model_preflight", "finish" if status.allowed else "blocked", asset=asset
        )
        classify_local(status, candidate)
        return status.allowed

    # Find a feasible route for both modalities before any generation.
    positions = {}
    cached_caption = await progress.text("caption") if progress is not None else None
    for kind in ("image", "text"):
        if kind == "text" and cached_caption is not None:
            continue
        for index, candidate in enumerate(chains[kind]):
            if await preflight(kind, candidate):
                positions[kind] = index
                break
        else:
            raise RankedUnavailableError

    async def generate(kind):
        for candidate in chains[kind][positions[kind] :]:
            if not await preflight(kind, candidate):
                continue
            generator = candidate.generator
            operation = None
            try:
                if kind == "text":
                    await admit(kind, candidate.key)
                    operation = f"ranked:text:{candidate.key}"
                    _claim_generation(progress, operation, "caption")
                    text, _ = await _generate_slot_caption(generator, prompt)
                    return text
                images = []
                for index, seed in enumerate(seeds):
                    image = (
                        await progress.image(index, candidate.key)
                        if progress is not None
                        else None
                    )
                    if image is None:
                        await admit(kind, candidate.key)
                        operation = f"ranked:image:{candidate.key}:{index}"
                        _claim_generation(progress, operation, "image", index + 1)
                        image, _ = await _generate_slot_image(
                            generator, prompt, seed, index
                        )
                        if not valid_vk_image(image) or image in images:
                            return None
                        if progress is not None:
                            await progress.save_image(index, image, candidate.key)
                        operation = None
                    if not valid_vk_image(image) or image in images:
                        return None
                    images.append(image)
                if progress is not None:
                    await progress.save_text("image_route", candidate.key)
                return images
            except LocalModelDisabledError:
                # Any partial gallery is private and discarded.
                continue
            except FreeOnlyDenied as exc:
                if progress is not None and exc.status.allowed:
                    raise RankedVerificationError from None
                classify_local(exc.status, candidate)
                # This typed exception represents local rejection before send.
                if progress is not None and operation is not None:
                    progress.clear_proven_generation_rejection(operation)
                continue
            except DefinitiveQuotaDeniedError as exc:
                if exc.scope == "pool":
                    if exc.pool != candidate.pool:
                        raise RankedUnavailableError from None
                    blocked_pools.add(exc.pool)
                if progress is not None and operation is not None:
                    progress.clear_proven_generation_rejection(operation)
                continue
        raise RankedUnavailableError

    # Keep one valid caption even if an image route later reaches its cap.
    text = cached_caption if cached_caption is not None else await generate("text")
    caption = text.strip() if isinstance(text, str) else ""
    if not caption or len(caption) > 400:
        return {"status": "invalid_caption"}
    if progress is not None and cached_caption is None:
        await progress.save_text("caption", caption)
    images = await generate("image")
    if images is None:
        return {"status": "invalid_or_duplicate_photo"}
    return caption, images


async def publish_slot(
    slot: str,
    channel: UUID,
    state_dir: Path,
    generator,
    platform: Platform,
    *,
    adapter_factory=VKAdapter,
    ranked_chains=None,
    admit=None,
    deadline=None,
    progress_redis_url=None,
    owner=None,
    progress_profile=None,
    publication_admission=None,
) -> dict:
    if not platform.photo_token or not platform.token:
        return {"status": "vk_authorization_required"}
    guid = slot_guid(channel, slot)
    if progress_redis_url is not None:
        return await _publish_resumable_slot(
            slot,
            owner,
            channel,
            state_dir,
            generator,
            platform,
            guid,
            adapter_factory,
            ranked_chains,
            admit,
            deadline,
            progress_redis_url,
            progress_profile,
            publication_admission,
        )
    if not claim_slot(state_dir, guid):
        return {"status": "slot_already_claimed"}

    prompt = cat_prompt(slot)
    seeds = slot_image_seeds(slot)
    try:
        async with asyncio.timeout_at(deadline):
            if ranked_chains is not None:
                try:
                    content = await _ranked_content(ranked_chains, admit, prompt, seeds)
                except RankedVerificationError:
                    return {"status": "ranked_route_verification_unknown"}
                except RankedUnavailableError:
                    return {"status": "ranked_routes_unavailable"}
                if isinstance(content, dict):
                    return content
                caption, images = content
            else:
                vk_event("model_preflight", "dispatch")
                await generator.preflight_pair()
                vk_event("model_preflight", "finish")
                text, _ = await _generate_slot_caption(generator, prompt)
                caption = text.strip() if isinstance(text, str) else ""
                if not caption or len(caption) > 400:
                    return {"status": "invalid_caption"}
                images = []
                for index, seed in enumerate(seeds):
                    image, _ = await _generate_slot_image(
                        generator, prompt, seed, index
                    )
                    if not valid_vk_image(image) or image in images:
                        return {"status": "invalid_or_duplicate_photo"}
                    images.append(image)
    except TimeoutError:
        return {"status": "generation_deadline_reached"}
    if deadline is not None and asyncio.get_running_loop().time() >= deadline:
        return {"status": "generation_deadline_reached"}
    try:
        async with asyncio.timeout_at(deadline):
            if publication_admission is not None:
                status = await publication_admission()
                if not status.allowed:
                    return {
                        "status": "workers_free_not_authorized",
                        "reason": status.reason,
                    }
            result = await adapter_factory(platform).publish_gallery(
                caption, tuple(images), guid=guid
            )
    except TimeoutError:
        return {"status": "publication_outcome_unknown"}
    if result.unknown_outcome:
        return {"status": "publication_outcome_unknown"}
    if not result.success:
        return {"status": "publication_failed"}
    return {
        "status": "published",
        "post_id": result.post_id,
        "post_url": result.post_url,
    }


async def _publish_resumable_slot(
    slot,
    owner,
    channel,
    state,
    generator,
    platform,
    guid,
    adapter_factory,
    ranked_chains,
    admit,
    deadline,
    redis_url,
    profile,
    publication_admission=None,
):
    # The CLI/cron owns the schedule and has already checked the target owner.
    # This never searches previous slots or widens the authorized slot window.
    from app.services.catruler_progress import (
        restore_terminal_result,
        save_terminal_receipt,
    )

    with progress_lock(state, guid) as acquired:
        if not acquired:
            return {"status": "gallery_busy"}
        progress = GalleryProgress.connect(
            redis_url, f"{owner}:{channel}", platform.channel_id, guid
        )
        try:
            if (state / f"{guid}.claimed").exists():
                return await restore_terminal_result(
                    state, guid, progress, "slot_already_claimed"
                )
            async with asyncio.timeout_at(deadline):
                if not await progress.bind(state, guid, claim_slot):
                    return {"status": "gallery_progress_lost"}
                mode = "ranked" if ranked_chains is not None else "single"
                if ranked_chains is not None:
                    mode += ":" + repr(
                        [
                            candidate.key
                            for kind in ("image", "text")
                            for candidate in ranked_chains[kind]
                        ]
                    )
                else:
                    mode += ":" + (profile or "default")
                previous_mode = await progress.text("profile")
                if previous_mode is not None and previous_mode != mode:
                    return {"status": "gallery_progress_mismatch"}
                if previous_mode is None:
                    if not progress.is_new:
                        return {"status": "gallery_progress_lost"}
                    await progress.save_text("profile", mode)
                prompt = cat_prompt(slot)
                saved_prompt = await progress.text("prompt")
                if saved_prompt is not None and saved_prompt != prompt:
                    return {"status": "gallery_progress_mismatch"}
                if saved_prompt is None:
                    if not progress.is_new:
                        return {"status": "gallery_progress_lost"}
                    await progress.save_text("prompt", prompt)
                cached_caption = await progress.text("caption")
                variant = (
                    await progress.text("image_route")
                    if ranked_chains is not None
                    else None
                )
                cached_images = [
                    (
                        await progress.image(index, variant)
                        if ranked_chains is None or variant
                        else None
                    )
                    for index in range(IMAGE_COUNT)
                ]
                if cached_caption and all(
                    valid_vk_image(image) for image in cached_images
                ):
                    caption, images = cached_caption, cached_images
                elif ranked_chains is not None:
                    try:
                        content = await _ranked_content(
                            ranked_chains,
                            admit,
                            prompt,
                            slot_image_seeds(slot),
                            progress,
                        )
                    except RankedVerificationError:
                        return {"status": "ranked_route_verification_unknown"}
                    except RankedUnavailableError:
                        return {"status": "ranked_routes_unavailable"}
                    if isinstance(content, dict):
                        return content
                    caption, images = content
                else:
                    vk_event("model_preflight", "dispatch")
                    await generator.preflight_pair()
                    vk_event("model_preflight", "finish")
                    if cached_caption is None:
                        _claim_generation(progress, "single:caption", "caption")
                        text, _ = await _generate_slot_caption(generator, prompt)
                        caption = text.strip() if isinstance(text, str) else ""
                        if not caption or len(caption) > 400:
                            return {"status": "invalid_caption"}
                        await progress.save_text("caption", caption)
                    else:
                        caption = cached_caption
                    images = []
                    for index, seed in enumerate(slot_image_seeds(slot)):
                        image = cached_images[index]
                        if image is None:
                            _claim_generation(
                                progress, f"single:image:{index}", "image", index + 1
                            )
                            image, _ = await _generate_slot_image(
                                generator, prompt, seed, index
                            )
                            if not valid_vk_image(image) or image in images:
                                return {"status": "invalid_or_duplicate_photo"}
                            await progress.save_image(index, image)
                        if not valid_vk_image(image) or image in images:
                            return {"status": "invalid_or_duplicate_photo"}
                        images.append(image)
                if not caption or len(caption) > 400:
                    return {"status": "invalid_caption"}
                if publication_admission is not None:
                    status = await publication_admission()
                    if not status.allowed:
                        return {
                            "status": "workers_free_not_authorized",
                            "reason": status.reason,
                        }
                result = await adapter_factory(platform).publish_resumable_gallery(
                    caption,
                    tuple(images),
                    guid=guid,
                    progress=progress,
                    claim=lambda: claim_slot(state, guid),
                )
            return await save_terminal_receipt(state, guid, result, progress)
        except GenerationUnresolvedError as exc:
            return {
                "status": "generation_result_unresolved",
                "kind": exc.kind,
                "frame": exc.frame,
            }
        except Exception as exc:
            if (state / f"{guid}.claimed").exists():
                result = {"status": "publication_outcome_unknown"}
                return await save_terminal_receipt(state, guid, result, progress)
            return {
                "status": "gallery_progress_unavailable",
                "reason": type(exc).__name__,
            }
        finally:
            try:
                await progress.close()
            except Exception:
                pass
