"""Private, expendable CatRuler progress; the disk wall claim is authoritative."""

import fcntl
import hashlib
import json
import os
import re
import stat
import tempfile
from contextlib import contextmanager
from pathlib import Path

from cryptography.fernet import InvalidToken
from redis.asyncio import Redis

from app.core.services.posters.vk_logging import vk_event, vk_scope
from app.core.utils.crypto import decrypt, encrypt

TTL = 48 * 3600
MAX_FRAME = 10 * 1024 * 1024
ATTACHMENT = re.compile(
    r"photo-?[1-9][0-9]{0,18}_[1-9][0-9]{0,18}(?:_[A-Za-z0-9_-]{1,256})?"
)


@contextmanager
def progress_lock(directory, guid):
    """Serialize a job across processes sharing the existing private state dir."""
    if not directory.is_absolute() or not re.fullmatch(r"[a-f0-9]{32}", guid):
        raise ValueError("Invalid progress scope")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        if info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise ValueError("Progress directory must be private")
        lock = os.open(
            f"{guid}.progress.lock",
            os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK,
            0o600,
            dir_fd=fd,
        )
        try:
            info = os.fstat(lock)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.getuid()
                or info.st_mode & 0o077
            ):
                raise ValueError("Invalid progress lock")
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                yield False
            else:
                yield True
        finally:
            os.close(lock)
    finally:
        os.close(fd)


class GalleryProgress:
    def __init__(self, client, channel, group, guid):
        if not re.fullmatch(r"[a-f0-9]{32}", guid) or not re.fullmatch(
            r"[1-9][0-9]{0,18}", group
        ):
            raise ValueError("Invalid progress scope")
        self.client = client
        self.group = group
        self.prefix = f"catruler:gallery:v1:{channel}:{group}:{guid}:"

    @classmethod
    def connect(cls, redis_url, channel, group, guid):
        return cls(
            Redis.from_url(
                redis_url,
                decode_responses=False,
                socket_timeout=3,
                socket_connect_timeout=3,
            ),
            channel,
            group,
            guid,
        )

    async def bind(self, directory, guid, claim_slot):
        """Refuse to silently regenerate a previously initialized expired/lost job."""
        marker = self._marker_guid(guid, "redis")
        known = (directory / f"{marker}.claimed").exists()
        cached = await self._get("initialized", 1)
        if known and cached != b"1":
            return False
        if not known:
            await self._put("initialized", b"1")
            if not claim_slot(directory, marker):
                return False
        self.directory, self.guid, self.claim_slot = directory, guid, claim_slot
        self.is_new = not known
        return True

    @staticmethod
    def _marker_guid(guid, purpose):
        return hashlib.sha256(
            f"catruler-progress-v1:{guid}:{purpose}".encode()
        ).hexdigest()[:32]

    def _save_marker(self, index):
        return self._marker_guid(self.guid, f"save:{self._index(index)}")

    def frame_save_started(self, index):
        return (self.directory / f"{self._save_marker(index)}.claimed").exists()

    def claim_frame_save(self, index):
        return self.claim_slot(self.directory, self._save_marker(index))

    def _generation_marker(self, name):
        return self._marker_guid(self.guid, f"generation:{name}")

    def generation_started(self, name):
        return (self.directory / f"{self._generation_marker(name)}.claimed").exists()

    def claim_generation(self, name):
        return self.claim_slot(self.directory, self._generation_marker(name))

    def clear_proven_generation_rejection(self, name):
        # The typed provider denial guarantees that no result was created.
        (self.directory / f"{self._generation_marker(name)}.claimed").unlink()

    async def close(self):
        await self.client.aclose()

    async def _get(self, key, max_size):
        data = await self.client.get(self.prefix + key)
        if data is not None and (not isinstance(data, bytes) or len(data) > max_size):
            raise ValueError("Invalid progress size")
        return data

    async def _put(self, key, data):
        await self.client.set(self.prefix + key, data, ex=TTL)
        if key in {"caption", "prompt", "profile", "image_route", "post_url"}:
            vk_event("redis", "stored", asset=key)

    @staticmethod
    def _text_size(name):
        return {"caption": 400, "prompt": 4000, "profile": 4000, "image_route": 400}[
            name
        ]

    async def save_text(self, name, value):
        if not value or len(value) > self._text_size(name):
            raise ValueError("Invalid gallery text")
        await self._put(name, value.encode())

    async def text(self, name):
        data = await self._get(name, 4 * self._text_size(name))
        if data is not None:
            vk_event("redis", "reused", asset=name)
            return data.decode()
        return None

    async def save_rejection(self, index, code):
        if isinstance(code, int) and not isinstance(code, bool) and 0 < code <= 100000:
            await self._put(f"save_rejected:{self._index(index)}", str(code).encode())

    async def rejection(self, index):
        data = await self._get(f"save_rejected:{self._index(index)}", 6)
        return int(data) if data is not None and data.isdigit() else None

    @staticmethod
    def _index(index):
        if not isinstance(index, int) or isinstance(index, bool) or not 0 <= index < 4:
            raise ValueError("Invalid frame index")
        return index

    def _image_key(self, index, variant):
        suffix = (
            ""
            if variant is None
            else ":" + hashlib.sha256(variant.encode()).hexdigest()[:20]
        )
        return f"image:{self._index(index)}{suffix}"

    async def image(self, index, variant=None):
        data = await self._get(self._image_key(index, variant), MAX_FRAME)
        if data is not None:
            with vk_scope(frame=index + 1):
                vk_event("redis", "reused", asset="frame")
        return data

    async def save_image(self, index, image, variant=None):
        if not isinstance(image, bytes) or not 8 < len(image) <= MAX_FRAME:
            raise ValueError("Invalid frame size")
        await self._put(self._image_key(index, variant), image)
        with vk_scope(frame=index + 1):
            vk_event("redis", "stored", asset="frame")

    def _attachment_scope(self, index, image):
        return f"{self.prefix}{self._index(index)}:{hashlib.sha256(image).hexdigest()}:"

    async def attachment(self, index, image):
        data = await self._get(f"attachment:{self._index(index)}", 2048)
        if data is None:
            return None
        try:
            value = decrypt(data.decode())
        except (InvalidToken, UnicodeDecodeError, ValueError):
            return None
        prefix = self._attachment_scope(index, image)
        attachment = value.removeprefix(prefix)
        return (
            attachment
            if value.startswith(prefix) and ATTACHMENT.fullmatch(attachment)
            else None
        )

    async def save_attachment(self, index, image, attachment):
        if not ATTACHMENT.fullmatch(attachment):
            raise ValueError("Invalid VK attachment")
        value = encrypt(self._attachment_scope(index, image) + attachment)
        await self._put(f"attachment:{self._index(index)}", value.encode())
        with vk_scope(frame=index + 1):
            vk_event("redis", "stored", asset="attachment")

    async def save_post(self, post_id):
        if not re.fullmatch(r"[1-9][0-9]{0,18}", str(post_id)):
            raise ValueError("Invalid VK post ID")
        await self._put(
            "post_url", f"https://vk.com/wall-{self.group}_{post_id}".encode()
        )


def write_receipt(state, guid, result):
    fd, filename = tempfile.mkstemp(prefix=f"{guid}.", suffix=".tmp", dir=state)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as file:
            json.dump(result, file)
            file.write("\n")
            file.flush()
            os.fsync(file.fileno())
        os.link(filename, state / f"{guid}.receipt.json")
        directory = os.open(state, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        Path(filename).unlink(missing_ok=True)


async def save_terminal_receipt(state, guid, result, progress):
    if result["status"] not in {
        "published",
        "publication_failed",
        "publication_outcome_unknown",
    }:
        return result
    try:
        write_receipt(state, guid, result)
    except OSError:
        return {**result, "receipt_saved": False}
    vk_event("wall", "receipt_saved")
    if result["status"] == "published":
        try:
            await progress.save_post(result["post_id"])
        except Exception:
            return {**result, "receipt_saved": True, "cache_saved": False}
    return {**result, "receipt_saved": True}


async def restore_terminal_result(state, guid, progress, status):
    """Report a prior result and restore its Redis mirror without a provider call."""
    result = {"status": status}
    try:
        path = state / f"{guid}.receipt.json"
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.getuid()
                or info.st_mode & 0o077
            ):
                return result
            data = stream.read(4097)
        if len(data) > 4096:
            return result
        receipt = json.loads(data)
        post_id = receipt.get("post_id")
        if receipt.get("status") != "published" or not re.fullmatch(
            r"[1-9][0-9]{0,18}", str(post_id)
        ):
            return result
        url = f"https://vk.com/wall-{progress.group}_{post_id}"
        if receipt.get("post_url") != url:
            return result
    except (OSError, ValueError, TypeError, AttributeError):
        return result
    result.update(post_id=str(post_id), post_url=url)
    try:
        await progress.save_post(post_id)
        vk_event("redis", "cache_backfilled", asset="post_url")
    except Exception:
        result["cache_saved"] = False
    return result
