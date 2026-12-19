import asyncio
import re
from abc import ABC, abstractmethod
from dataclasses import dataclass, field

import httpx
import structlog

from app.core.services.posters.vk_auth import trusted_upload_url
from app.core.services.posters.vk_logging import vk_event, vk_http_post, vk_scope
from app.core.settings import get_settings

logger = structlog.get_logger(__name__)


@dataclass
class Platform:
    type: str
    channel_id: str
    token: str = field(repr=False)
    photo_token: str | None = field(default=None, repr=False)
    vk_id_photo_api: bool = False


@dataclass
class PublishResult:
    platform: str
    channel_id: str
    success: bool
    post_id: str | None = None
    post_url: str | None = None
    error: str | None = None
    unknown_outcome: bool = False


class BaseAdapter(ABC):
    def __init__(self, platform: Platform, request_timeout: float | None = None):
        self.platform = platform
        self.request_timeout = request_timeout

    @abstractmethod
    async def publish(
        self,
        text: str,
        image_bytes: bytes | None = None,
    ) -> PublishResult: ...

    def _timeout(self) -> httpx.Timeout:
        timeout = self.request_timeout or get_settings().PUBLISH_REQUEST_TIMEOUT
        return httpx.Timeout(timeout=timeout, connect=min(timeout, 5.0))

    def _provider_error(self, exc: httpx.HTTPError) -> str:
        if isinstance(exc, httpx.HTTPStatusError):
            return f"provider error: {exc.response.status_code}"
        return "provider error: connection failed"


class TelegramAdapter(BaseAdapter):
    BASE = "https://api.telegram.org/bot{token}/{method}"

    def _url(self, method: str) -> str:
        return self.BASE.format(token=self.platform.token, method=method)

    async def publish(
        self,
        text: str,
        image_bytes: bytes | None = None,
    ) -> PublishResult:
        try:
            async with httpx.AsyncClient(timeout=self._timeout()) as client:
                if image_bytes:
                    return await self._send_photo(client, text, image_bytes)
                return await self._send_message(client, text)
        except httpx.HTTPError as exc:
            return PublishResult(
                platform="telegram",
                channel_id=self.platform.channel_id,
                success=False,
                error=self._provider_error(exc),
                unknown_outcome=not isinstance(exc, httpx.HTTPStatusError),
            )

    async def _send_message(
        self,
        client: httpx.AsyncClient,
        text: str,
    ) -> PublishResult:
        response = await client.post(
            self._url("sendMessage"),
            json={
                "chat_id": self.platform.channel_id,
                "text": text,
                "parse_mode": "HTML",
            },
        )
        response.raise_for_status()
        return self._parse(response.json())

    async def _send_photo(
        self,
        client: httpx.AsyncClient,
        caption: str,
        image_bytes: bytes,
    ) -> PublishResult:
        response = await client.post(
            self._url("sendPhoto"),
            data={
                "chat_id": self.platform.channel_id,
                "caption": caption,
                "parse_mode": "HTML",
            },
            files={"photo": ("image.jpg", image_bytes, "image/jpeg")},
        )
        response.raise_for_status()
        return self._parse(response.json())

    def _parse(self, data: dict) -> PublishResult:
        if data.get("ok"):
            message = data["result"]
            post_id = str(message["message_id"])
            return PublishResult(
                platform="telegram",
                channel_id=self.platform.channel_id,
                success=True,
                post_id=post_id,
                post_url=self._build_post_url(post_id),
            )
        return PublishResult(
            platform="telegram",
            channel_id=self.platform.channel_id,
            success=False,
            error=data.get("description", "unknown error"),
        )

    def _build_post_url(self, post_id: str) -> str | None:
        if self.platform.channel_id.startswith("@"):
            return f"https://t.me/{self.platform.channel_id[1:]}/{post_id}"
        return None


def valid_vk_image(image: object) -> bool:
    return (
        isinstance(image, bytes)
        and 8 < len(image) <= 10 * 1024 * 1024
        and image.startswith((b"\x89PNG\r\n\x1a\n", b"\xff\xd8\xff"))
    )


class VKPhotoSaveRejectedError(Exception):
    def __init__(self, code: int):
        self.code = code


class VKAdapter(BaseAdapter):
    BASE = "https://api.vk.com/method/{method}"
    VERSION = "5.199"

    def _params(self, **kwargs: str | int) -> dict[str, str | int]:
        return {"access_token": self.platform.token, "v": self.VERSION, **kwargs}

    async def publish(
        self,
        text: str,
        image_bytes: bytes | None = None,
    ) -> PublishResult:
        return await self._publish_images(
            text, () if image_bytes is None else (image_bytes,)
        )

    async def publish_gallery(
        self, text: str, images: tuple[bytes, ...], *, guid: str
    ) -> PublishResult:
        if len(images) != 4 or not re.fullmatch(r"[a-f0-9]{32}", guid):
            return self._failed("CatRuler gallery requires four photos and a slot ID")
        with vk_scope(guid=guid):
            return await self._publish_images(text, images, guid=guid)

    async def publish_resumable_gallery(self, text, images, *, guid, progress, claim):
        """Cache saved photos, but dispatch wall.post only after the durable claim."""
        with vk_scope(guid=guid):
            if (
                len(images) != 4
                or not re.fullmatch(r"[a-f0-9]{32}", guid)
                or not all(valid_vk_image(image) for image in images)
                or len(set(images)) != 4
                or not self.platform.photo_token
            ):
                return {"status": "invalid_gallery"}
            attachments = []
            pending = []
            blocked = []
            rejected_errors = {}
            async with httpx.AsyncClient(
                timeout=self._timeout(), trust_env=False, follow_redirects=False
            ) as client:
                for index, image in enumerate(images):
                    with vk_scope(frame=index + 1):
                        attachment = await progress.attachment(index, image)
                        if attachment is not None:
                            vk_event("redis", "reused", asset="attachment")
                        if attachment is None:
                            if index:
                                await asyncio.sleep(1)
                            if progress.frame_save_started(index):
                                vk_event("save", "blocked")
                                blocked.append(index + 1)
                                code = await progress.rejection(index)
                                if code is not None:
                                    rejected_errors[index + 1] = code
                                continue
                            try:
                                attachment = await self._upload_photo(
                                    client,
                                    image,
                                    before_save=lambda: progress.claim_frame_save(
                                        index
                                    ),
                                )
                            except VKPhotoSaveRejectedError as exc:
                                await progress.save_rejection(index, exc.code)
                                rejected_errors[index + 1] = exc.code
                                attachment = None
                            except httpx.HTTPError:
                                attachment = None
                            if attachment is not None:
                                await progress.save_attachment(index, image, attachment)
                        if attachment is None:
                            vk_event(
                                "job",
                                (
                                    "blocked"
                                    if progress.frame_save_started(index)
                                    else "pending"
                                ),
                                asset="frame",
                            )
                            (
                                blocked
                                if progress.frame_save_started(index)
                                else pending
                            ).append(index + 1)
                        else:
                            attachments.append(attachment)
                if pending or blocked:
                    return {
                        "status": "gallery_pending",
                        "pending_frames": pending,
                        "blocked_frames": blocked,
                        **({"save_errors": rejected_errors} if rejected_errors else {}),
                    }
                if len(set(attachments)) != 4:
                    return {"status": "duplicate_attachments"}
                if not claim():
                    vk_event("wall", "claim_rejected")
                    return {"status": "gallery_already_claimed"}
                try:
                    result = await self._wall_post(
                        client, text, ",".join(attachments), guid=guid
                    )
                except Exception:
                    return {"status": "publication_outcome_unknown"}
            if result.unknown_outcome:
                return {"status": "publication_outcome_unknown"}
            if not result.success:
                return {"status": "publication_failed"}
            if not re.fullmatch(r"[1-9][0-9]{0,18}", str(result.post_id)):
                return {"status": "publication_outcome_unknown"}
            return {
                "status": "published",
                "post_id": str(result.post_id),
                "post_url": f"https://vk.com/wall-{self.platform.channel_id}_{result.post_id}",
            }

    def _failed(self, reason: str) -> PublishResult:
        return PublishResult(
            platform="vk",
            channel_id=self.platform.channel_id,
            success=False,
            error=reason,
        )

    async def _publish_images(
        self, text: str, images: tuple[bytes, ...], *, guid: str | None = None
    ) -> PublishResult:
        if any(not valid_vk_image(image) for image in images):
            return self._failed("VK photo must be a non-empty PNG or JPEG")
        if images and not self.platform.photo_token:
            return self._failed("VK photo authorization missing or expired")
        wall_started = False
        try:
            async with httpx.AsyncClient(
                timeout=self._timeout(), trust_env=False, follow_redirects=False
            ) as client:
                attachments: list[str] = []
                for index, image in enumerate(images):
                    with vk_scope(frame=index + 1 if guid is not None else None):
                        if guid is not None and index:
                            await asyncio.sleep(1)
                        attachment = await self._upload_photo(client, image)
                        if attachment is None:
                            return self._failed("Failed to upload photo")
                        attachments.append(attachment)
                if len(set(attachments)) != len(attachments):
                    return self._failed("VK returned duplicate photo IDs")
                wall_started = True
                return await self._wall_post(
                    client,
                    text,
                    ",".join(attachments) or None,
                    guid=guid,
                )
        except httpx.HTTPError as exc:
            return PublishResult(
                platform="vk",
                channel_id=self.platform.channel_id,
                success=False,
                error=self._provider_error(exc),
                unknown_outcome=wall_started,
            )

    async def delete_post(self, post_id: str) -> bool:
        async with httpx.AsyncClient(timeout=self._timeout()) as client:
            response = await client.post(
                self.BASE.format(method="wall.delete"),
                data=self._params(
                    owner_id=f"-{self.platform.channel_id}", post_id=post_id
                ),
            )
            response.raise_for_status()
            body = response.json()
            value = body.get("response")
            return "error" not in body and type(value) in (int,) and value == 1

    async def post_absent(self, post_id: str) -> bool | None:
        async with httpx.AsyncClient(timeout=self._timeout()) as client:
            response = await client.post(
                self.BASE.format(method="wall.getById"),
                data=self._params(posts=f"-{self.platform.channel_id}_{post_id}"),
            )
            response.raise_for_status()
            body = response.json()
            if "error" in body:
                return None
            payload = body.get("response")
            if isinstance(payload, dict):
                payload = payload.get("items")
            if not isinstance(payload, list):
                return None
            if not payload:
                return True
            # A different owner/post or malformed response cannot prove absence.
            if len(payload) != 1 or not isinstance(payload[0], dict):
                return None
            item = payload[0]
            if (
                type(item.get("id")) not in (int,)
                or str(item["id"]) != post_id
                or type(item.get("owner_id")) not in (int,)
                or item["owner_id"] != -int(self.platform.channel_id)
            ):
                return None
            deleted = item.get("is_deleted", 0)
            if type(deleted) not in (int,) or deleted not in (0, 1):
                return None
            return deleted == 1

    async def _upload_photo(
        self,
        client: httpx.AsyncClient,
        image_bytes: bytes,
        *,
        before_save=None,
    ) -> str | None:
        base = (
            "https://api.vk.ru/method/{method}"
            if self.platform.vk_id_photo_api
            else self.BASE
        )
        params = {
            "access_token": self.platform.photo_token,
            "v": self.VERSION,
            "group_id": self.platform.channel_id,
        }
        try:
            uploaded = await self._receive_upload(client, base, params, image_bytes)
            if uploaded is None:
                return None
            if uploaded["photo"] == "[]":
                return None
            data = {
                **params,
                **{key: uploaded[key] for key in ("photo", "server", "hash")},
            }
            if before_save is not None and not before_save():
                return None
            save_response = await vk_http_post(
                client, "save", base.format(method="photos.saveWallPhoto"), data=data
            )
            save_response.raise_for_status()
            response = save_response.json()
            error = response.get("error")
            if (
                isinstance(error, dict)
                and isinstance(error.get("error_code"), int)
                and not isinstance(error.get("error_code"), bool)
                and "response" not in response
            ):
                if before_save is not None:
                    raise VKPhotoSaveRejectedError(error["error_code"])
                return None
            photo = response["response"][0]
            owner, photo_id = photo["owner_id"], photo["id"]
            if (
                not isinstance(owner, int)
                or isinstance(owner, bool)
                or owner == 0
                or not isinstance(photo_id, int)
                or isinstance(photo_id, bool)
                or photo_id <= 0
            ):
                return None
            access_key = photo.get("access_key")
            if access_key:
                if not isinstance(access_key, str) or not re.fullmatch(
                    r"[A-Za-z0-9_-]{1,256}", access_key
                ):
                    return None
                return f"photo{owner}_{photo_id}_{access_key}"
            return f"photo{owner}_{photo_id}"
        except (ValueError, KeyError, TypeError, IndexError, AttributeError):
            return None

    async def _receive_upload(self, client, base, params, image_bytes):
        """Retry only the temporary upload, never saveWallPhoto or wall.post."""
        delays = (1, 3)
        png = image_bytes.startswith(b"\x89PNG\r\n\x1a\n")
        name, mime = ("image.png", "image/png") if png else ("image.jpg", "image/jpeg")
        for attempt in range(len(delays) + 1):
            grant = await vk_http_post(
                client,
                "upload_address",
                base.format(method="photos.getWallUploadServer"),
                data=params,
                attempt=attempt + 1,
            )
            grant.raise_for_status()
            upload_url = grant.json()["response"]["upload_url"]
            if not isinstance(upload_url, str) or not trusted_upload_url(upload_url):
                return None
            try:
                response = await vk_http_post(
                    client,
                    "upload",
                    upload_url,
                    files={"photo": (name, image_bytes, mime)},
                    attempt=attempt + 1,
                )
                response.raise_for_status()
                return response.json()
            except httpx.HTTPStatusError as exc:
                status = exc.response.status_code
                # A temporary upload URL can disappear after it is issued.
                if status not in {404, 500, 502, 503, 504}:
                    raise
            except (
                httpx.ConnectError,
                httpx.TimeoutException,
                httpx.RemoteProtocolError,
            ):
                status = None
            except ValueError:
                status = response.status_code
                vk_event("upload", "malformed", http_status=status, attempt=attempt + 1)
            if attempt == len(delays):
                vk_event("upload", "exhausted", http_status=status, attempt=attempt + 1)
                return None
            vk_event("upload", "retry", http_status=status, attempt=attempt + 1)
            await asyncio.sleep(delays[attempt])
        return None

    @staticmethod
    def _vk_error(data: dict) -> str:
        error = data.get("error")
        code = error.get("error_code") if isinstance(error, dict) else None
        return (
            f"VK error {code}"
            if isinstance(code, int) and not isinstance(code, bool)
            else "VK rejected publication"
        )

    async def _wall_post(
        self,
        client: httpx.AsyncClient,
        text: str,
        attachment: str | None,
        *,
        guid: str | None = None,
    ) -> PublishResult:
        params = self._params(
            owner_id=f"-{self.platform.channel_id}",
            from_group=1,
            message=text,
        )
        if attachment:
            params["attachments"] = attachment
        if guid:
            params["guid"] = guid

        response = await vk_http_post(
            client, "wall", self.BASE.format(method="wall.post"), data=params
        )
        response.raise_for_status()
        try:
            data = response.json()
            if isinstance(data, dict) and "error" in data:
                error = data["error"]
                if (
                    isinstance(error, dict)
                    and isinstance(error.get("error_code"), int)
                    and not isinstance(error["error_code"], bool)
                ):
                    return PublishResult(
                        platform="vk",
                        channel_id=self.platform.channel_id,
                        success=False,
                        error=self._vk_error(data),
                    )
                raise ValueError
            value = data["response"]["post_id"]
            if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
                raise ValueError
            post_id = str(value)
        except (ValueError, KeyError, TypeError):
            return PublishResult(
                platform="vk",
                channel_id=self.platform.channel_id,
                success=False,
                unknown_outcome=True,
                error="VK publication outcome is unknown: invalid response",
            )
        return PublishResult(
            platform="vk",
            channel_id=self.platform.channel_id,
            success=True,
            post_id=post_id,
            post_url=f"https://vk.com/wall-{self.platform.channel_id}_{post_id}",
        )


ADAPTERS: dict[str, type[BaseAdapter]] = {
    "telegram": TelegramAdapter,
    "vk": VKAdapter,
}


class SocialPublisher:
    def __init__(self, platforms: list[Platform]):
        self._adapters: list[BaseAdapter] = []
        for platform in platforms:
            adapter_cls = ADAPTERS.get(platform.type.lower())
            if adapter_cls is None:
                raise ValueError(
                    f"Unknown platform '{platform.type}'. Available: {list(ADAPTERS)}"
                )
            self._adapters.append(adapter_cls(platform))

    async def publish(
        self,
        text: str,
        image_bytes: bytes | None = None,
    ) -> list[PublishResult]:
        results = await asyncio.gather(
            *(adapter.publish(text, image_bytes) for adapter in self._adapters)
        )
        for result in results:
            logger.info(
                "publish_result",
                platform=result.platform,
                channel_id=result.channel_id,
                success=result.success,
                post_id=result.post_id,
                post_url=result.post_url,
                error=result.error,
            )
        return results

    def publish_sync(
        self,
        text: str,
        image_bytes: bytes | None = None,
    ) -> list[PublishResult]:
        return asyncio.run(self.publish(text, image_bytes))
