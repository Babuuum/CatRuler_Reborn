"""Publish an existing approved gallery once; default validates offline."""

import argparse
import asyncio
import hashlib
import json
import os
import re
import stat
import tempfile
from pathlib import Path
from uuid import UUID

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.db.models.models import PlatformEnum
from app.core.services.posters.poster import Platform, VKAdapter, valid_vk_image
from app.core.services.posters.vk_auth import load_grant
from app.core.services.posters.vk_id_refresh import renewable_photo_token
from app.core.settings import get_settings
from app.repositories import channel_repo
from app.services.catruler_daily import claim_slot
from tools.functional.image_validation import image_extension

MAX_IMAGE = 10 * 1024 * 1024
TIMEOUT = 120


def read_image(path):
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(path, flags), "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or not 8 < info.st_size <= MAX_IMAGE:
            raise ValueError("invalid_image")
        data = stream.read(MAX_IMAGE + 1)
    if not valid_vk_image(data) or image_extension(data) not in {"png", "jpg"}:
        raise ValueError("invalid_image")
    return data


def prepare(owner, channel, group, caption, files):
    if (
        not re.fullmatch(r"[1-9][0-9]{0,18}", group)
        or not 1 <= len(caption) <= 400
        or not caption.strip()
    ):
        raise ValueError("invalid_target_or_caption")
    images = tuple(map(read_image, files))
    if len(images) != 4 or len(set(images)) != 4:
        raise ValueError("invalid_or_duplicate_images")
    identifier = hashlib.sha256(
        json.dumps(
            [
                "catruler-operator-gallery-v1",
                str(owner),
                str(channel),
                group,
                caption,
                [hashlib.sha256(image).hexdigest() for image in images],
            ],
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode()
    ).hexdigest()
    return identifier[:32], images


async def authorize(settings, owner, channel, group):
    engine = create_async_engine(settings.database_url, pool_pre_ping=True)
    try:
        async with async_sessionmaker(engine)() as db:
            row = await channel_repo.get_by_id(db, channel)
            if (
                row is None
                or row.user_id != owner
                or not row.is_active
                or row.platform != PlatformEnum.vk
                or row.vk_config is None
                or row.vk_config.group_id != group
                or not row.vk_config.community_token
            ):
                return None
            community_token = row.vk_config.community_token
    finally:
        await engine.dispose()
    if settings.VK_ID_REFRESH_ENABLED:
        if not settings.VK_ID_REFRESH_FILE or (
            Path(settings.VK_ID_REFRESH_FILE).resolve()
            == Path(settings.VK_PHOTO_AUTH_FILE).resolve()
        ):
            return None
        photo = await asyncio.to_thread(
            renewable_photo_token,
            settings.VK_ID_REFRESH_FILE,
            channel,
            group,
            client_id=settings.VK_ID_REFRESH_CLIENT_ID,
            redirect_uri=settings.VK_ID_REFRESH_REDIRECT_URI,
            user_id=settings.VK_ID_REFRESH_USER_ID,
        )
    else:
        photo = load_grant(
            settings.VK_PHOTO_AUTH_FILE, channel, group, min_valid_seconds=TIMEOUT + 60
        )
    if not photo or photo == community_token:
        return None
    return Platform(
        "vk",
        group,
        community_token,
        photo,
        vk_id_photo_api=settings.VK_ID_REFRESH_ENABLED,
    )


def write_receipt(state, guid, result):
    fd, filename = tempfile.mkstemp(prefix=f"{guid}.", suffix=".tmp", dir=state)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as file:
            json.dump(result, file)
            file.write("\n")
            file.flush()
            os.fsync(file.fileno())
        os.replace(filename, state / f"{guid}.receipt.json")
        directory = os.open(state, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        Path(filename).unlink(missing_ok=True)


async def send(owner, channel, group, caption, state, guid, images):
    settings = get_settings()
    try:
        matches = (
            UUID(settings.CATRULER_DAILY_OWNER_ID) == owner
            and UUID(settings.CATRULER_DAILY_CHANNEL_ID) == channel
            and settings.CATRULER_DAILY_GROUP_ID == group
        )
        cron_state = Path(settings.CATRULER_DAILY_STATE_DIR)
        configured_state = Path(settings.CATRULER_GALLERY_STATE_DIR)
        if (
            not matches
            or not configured_state.is_absolute()
            or state != configured_state
            or state.resolve() != state
            or not cron_state.is_absolute()
            or not state.is_absolute()
            or state.resolve().is_relative_to(cron_state.resolve())
            or cron_state.resolve().is_relative_to(state.resolve())
        ):
            return {"status": "target_or_state_not_authorized"}
        try:
            (state / f"{guid}.claimed").lstat()
        except FileNotFoundError:
            pass
        else:
            return {"status": "gallery_already_claimed"}
        async with asyncio.timeout(TIMEOUT):
            platform = await authorize(settings, owner, channel, group)
        if platform is None:
            return {"status": "vk_authorization_required"}
        if not claim_slot(state, guid):
            return {"status": "gallery_already_claimed"}
    except Exception:
        return {"status": "preflight_unavailable"}
    try:
        async with asyncio.timeout(TIMEOUT):
            result = await VKAdapter(platform).publish_gallery(
                caption, images, guid=guid
            )
        if result.unknown_outcome:
            receipt = {"status": "publication_outcome_unknown"}
        elif not result.success:
            receipt = {"status": "publication_failed"}
        elif not re.fullmatch(r"[1-9][0-9]{0,18}", str(result.post_id)):
            receipt = {"status": "publication_outcome_unknown"}
        else:
            post_id = str(result.post_id)
            receipt = {
                "status": "published",
                "post_id": post_id,
                "post_url": f"https://vk.com/wall-{group}_{post_id}",
            }
    except Exception:
        receipt = {"status": "publication_outcome_unknown"}
    try:
        write_receipt(state, guid, receipt)
    except OSError:
        return {**receipt, "receipt_saved": False}
    return {**receipt, "receipt_saved": True}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--owner", required=True, type=UUID)
    parser.add_argument("--channel", required=True, type=UUID)
    parser.add_argument("--group", required=True)
    parser.add_argument("--caption", required=True)
    parser.add_argument("--image", action="append", required=True, type=Path)
    parser.add_argument("--state-dir", type=Path)
    parser.add_argument("--approve-gallery", metavar="DRY_RUN_ID")
    args = parser.parse_args(argv)
    try:
        if len(args.image) != 4:
            raise ValueError
        guid, images = prepare(
            args.owner, args.channel, args.group, args.caption, args.image
        )
    except (OSError, ValueError):
        print(json.dumps({"status": "invalid_local_gallery"}))
        return 2
    if args.approve_gallery is None:
        result = {
            "status": "dry_run",
            "approval_id": guid,
            "images": len(images),
            "target_verified": False,
        }
    elif args.approve_gallery != guid or args.state_dir is None:
        result = {"status": "approval_or_state_required"}
    else:
        try:
            result = asyncio.run(
                send(
                    args.owner,
                    args.channel,
                    args.group,
                    args.caption,
                    args.state_dir,
                    guid,
                    images,
                )
            )
        except Exception:
            result = {"status": "preflight_unavailable"}
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result["status"] in {"dry_run", "published"} else 2


if __name__ == "__main__":
    raise SystemExit(main())
