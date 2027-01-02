import asyncio
import re
from abc import ABC, abstractmethod
from contextlib import nullcontext
from dataclasses import dataclass, field

import httpx
import structlog

from app.core.services.posters.vk_auth import trusted_upload_url
from app.core.services.posters.vk_logging import vk_event, vk_http_post, vk_scope
from app.core.settings import get_settings
from app.publication_queue import vk_temp
from app.publication_queue.vk_diagnostics import Mark, Op, mark, observe_vk_error

logger = structlog.get_logger(__name__)


@dataclass
class Platform:
    type: str
    channel_id: str
    token: str = field(repr=False)
    photo_token: str | None = field(default=None, repr=False)
    vk_id_photo_api: bool = False
    photo_album_id: int | None = None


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


@dataclass(frozen=True, slots=True)
class VKPhoto:
    owner: int
    photo_id: int
    _access_key: str | None = field(repr=False, compare=False)

    def __getstate__(self):
        raise TypeError("VK photo rendering is process-local")

    def render(self) -> str:
        suffix = f"_{self._access_key}" if self._access_key else ""
        return f"photo{self.owner}_{self.photo_id}{suffix}"


@dataclass(frozen=True)
class RetryUpload:
    status: int | None


def _unique_fields(pairs):
    data = dict(pairs)
    if len(data) != len(pairs):
        raise ValueError
    return data


def _invalid_constant(value):
    raise ValueError


def _body(response, strict):
    if strict:
        value = response.json(
            object_pairs_hook=_unique_fields, parse_constant=_invalid_constant
        )
        mark(Mark.JSON_OK)
        return value
    return response.json()


@dataclass(frozen=True)
class VKRejection:
    """Parsed provider error. Queue policy must still qualify the code."""

    code: int


def _payload(response, *, strict, wall=False):
    data = _body(response, strict)
    if strict and (not isinstance(data, dict) or len(data) != 1):
        raise ValueError
    if isinstance(data, dict) and "error" in data:
        error = data["error"]
        code = error.get("error_code") if isinstance(error, dict) else None
        if (
            isinstance(code, int)
            and not isinstance(code, bool)
            and (wall or "response" not in data)
        ):
            if strict and (
                code <= 0
                or error.keys() - {"error_code", "error_msg"}
                or not isinstance(error.get("error_msg", ""), str)
            ):
                raise ValueError
            mark(Mark.REJECTED)
            observe_vk_error(code)
            return VKRejection(code)
        if wall or strict:
            raise ValueError
    return data["response"]


_TEMP_TRANSIENT = {404, 500, 502, 503, 504}


async def _vk_call(client, stage, url, *, on_start, **kwargs):
    if on_start is not None:
        on_start(stage)
    mark(Mark.CLIENT)
    return await vk_http_post(client, stage, url, **kwargs)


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

    def _photo_target(self):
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
        if self.platform.photo_album_id is not None:
            if (
                not self.platform.vk_id_photo_api
                or type(self.platform.photo_album_id) not in (int,)
                or not 0 < self.platform.photo_album_id < 2**63
            ):
                raise ValueError("invalid album route")
            params["album_id"] = str(self.platform.photo_album_id)
        return base, params

    async def _upload_photo(
        self,
        client: httpx.AsyncClient,
        image_bytes: bytes,
        *,
        before_save=None,
    ) -> str | None:
        base, params = self._photo_target()
        try:
            uploaded = await self._receive_upload(client, base, params, image_bytes)
            if uploaded is None:
                return None
            photo = await self._save_once(
                client, base, params, uploaded, before_save=before_save
            )
            if isinstance(photo, VKRejection):
                if before_save is not None:
                    raise VKPhotoSaveRejectedError(photo.code)
                return None
            return photo.render() if photo else None
        except (ValueError, KeyError, TypeError, IndexError, AttributeError):
            return None

    async def _receive_upload(self, client, base, params, image_bytes):
        """Retry only the temporary upload, never saveWallPhoto or wall.post."""
        delays = (1, 3)
        for attempt in range(len(delays) + 1):
            result = await self._temp_once(
                client, base, params, image_bytes, attempt + 1
            )
            if not isinstance(result, RetryUpload):
                return result
            status = result.status
            if attempt == len(delays):
                vk_event("upload", "exhausted", http_status=status, attempt=attempt + 1)
                return None
            vk_event("upload", "retry", http_status=status, attempt=attempt + 1)
            await asyncio.sleep(delays[attempt])
        return None

    async def _temp_once(
        self,
        client,
        base,
        params,
        image_bytes,
        attempt,
        *,
        strict=False,
        on_start=None,
        used_urls=None,
        diagnostic_scope=None,
    ):
        """One fresh grant and at most one upload. No sleeping or looping."""
        png = image_bytes.startswith(b"\x89PNG\r\n\x1a\n")
        name, mime = ("image.png", "image/png") if png else ("image.jpg", "image/jpeg")
        album = self.platform.photo_album_id is not None
        if album and not strict:
            return None  # album is only available within the durable queue
        files = (
            vk_temp.strict_files(image_bytes, album=album)
            if strict
            else {"photo": (name, image_bytes, mime)}
        )
        with diagnostic_scope(Op.GRANT) if diagnostic_scope else nullcontext():
            grant = await _vk_call(
                client,
                "upload_address",
                base.format(
                    method=(
                        "photos.getUploadServer"
                        if album
                        else "photos.getWallUploadServer"
                    )
                ),
                data=params,
                attempt=attempt,
                on_start=on_start,
            )
            grant.raise_for_status()
            grant_data = (
                _payload(grant, strict=True) if strict else grant.json()["response"]
            )
            if isinstance(grant_data, VKRejection):
                return grant_data
            if strict and {
                "error",
                "response",
                "error_code",
                "post_id",
                "photo",
                "hash",
            }.intersection(grant_data):
                raise ValueError
            if album and (
                type(grant_data.get("album_id")) not in (int,)
                or grant_data["album_id"] != self.platform.photo_album_id
            ):
                return None
            upload_url = grant_data["upload_url"]
            if not isinstance(upload_url, str) or not trusted_upload_url(upload_url):
                return None
            if used_urls is not None:
                endpoint = httpx.URL(upload_url).copy_with(fragment=None)
                if endpoint in used_urls:
                    return None
                used_urls.add(endpoint)
            mark(Mark.SHAPE_OK | Mark.OK)
        with diagnostic_scope(Op.UPLOAD) if diagnostic_scope else nullcontext():
            try:
                response = await _vk_call(
                    client,
                    "upload",
                    upload_url,
                    files=files,
                    attempt=attempt,
                    on_start=on_start,
                )
                if strict and response.status_code in _TEMP_TRANSIENT:
                    # A body may contradict the status. Never replay ambiguous evidence.
                    ticket = vk_temp.current()
                    if response.content:
                        if ticket is not None:
                            ticket.shape((0, 0, 0, 0, 0), 2)
                        return None
                    if ticket is not None:
                        ticket.shape((0, 0, 0, 0, 0), 3)
                    mark(Mark.RETRY)
                    return RetryUpload(response.status_code)
                response.raise_for_status()
                if strict:
                    fields, uploaded, original, decision = vk_temp.parse_upload(
                        response, album=album
                    )
                    if fields[0] not in (7, 8, 9):
                        mark(Mark.JSON_OK)
                    if decision in (4, 5):
                        mark(Mark.RETRY)
                        return vk_temp.BlankRetry()
                    if isinstance(original, dict) and "error" in original:
                        return _payload(response, strict=True)
                    if uploaded is None:
                        return None
                else:
                    uploaded = _body(response, strict)
                mark(Mark.SHAPE_OK | Mark.OK)
                return uploaded
            except httpx.HTTPStatusError as exc:
                status = exc.response.status_code
                # A temporary upload URL can disappear after it is issued.
                if strict or status not in _TEMP_TRANSIENT:
                    raise
            except (
                httpx.ConnectError,
                httpx.TimeoutException,
                httpx.RemoteProtocolError,
            ):
                if strict:
                    raise
                status = None
            except ValueError:
                if strict:
                    raise
                status = response.status_code
                vk_event("upload", "malformed", http_status=status, attempt=attempt)
            return RetryUpload(status)

    async def _save_once(
        self,
        client,
        base,
        params,
        uploaded,
        *,
        before_save=None,
        strict=False,
        on_start=None,
    ) -> VKPhoto | VKRejection | None:
        album = self.platform.photo_album_id is not None
        if album and not strict:
            return None
        if uploaded["photo"] == "[]":
            return None
        data = {
            **params,
            "photos_list" if album else "photo": uploaded["photo"],
            **{key: uploaded[key] for key in ("server", "hash")},
        }
        if before_save is not None and not before_save():
            return None
        response = await _vk_call(
            client,
            "save",
            base.format(method="photos.save" if album else "photos.saveWallPhoto"),
            data=data,
            on_start=on_start,
        )
        response.raise_for_status()
        items = _payload(response, strict=strict)
        if isinstance(items, VKRejection):
            return items
        if strict and (not isinstance(items, list) or len(items) != 1):
            raise ValueError
        photo = items[0]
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
        if album and (
            owner != -int(self.platform.channel_id)
            or type(photo.get("album_id")) not in (int,)
            or photo["album_id"] != self.platform.photo_album_id
        ):
            return None
        access_key = photo.get("access_key")
        if access_key or (strict and "access_key" in photo):
            if not isinstance(access_key, str) or not re.fullmatch(
                r"[A-Za-z0-9_-]{1,256}", access_key
            ):
                return None
        if strict and {
            "error",
            "response",
            "error_code",
            "post_id",
            "photo_id",
        }.intersection(photo):
            raise ValueError
        mark(Mark.SHAPE_OK | Mark.OK)
        return VKPhoto(owner, photo_id, access_key or None)

    @staticmethod
    def _vk_error(data: dict) -> str:
        error = data.get("error")
        code = error.get("error_code") if isinstance(error, dict) else None
        return (
            f"VK error {code}"
            if isinstance(code, int) and not isinstance(code, bool)
            else "VK rejected publication"
        )

    async def _wall_once(
        self, client, text, attachment, *, guid=None, strict=False, on_start=None
    ) -> int | VKRejection | None:
        params = self._params(
            owner_id=f"-{self.platform.channel_id}",
            from_group=1,
            message=text,
        )
        if attachment:
            params["attachments"] = attachment
        if guid:
            params["guid"] = guid

        response = await _vk_call(
            client,
            "wall",
            self.BASE.format(method="wall.post"),
            data=params,
            on_start=on_start,
        )
        response.raise_for_status()
        try:
            payload = _payload(response, strict=strict, wall=True)
            if isinstance(payload, VKRejection):
                return payload
            if strict and payload.keys() - {"post_id", "owner_id"}:
                raise ValueError
            if (
                strict
                and "owner_id" in payload
                and (
                    type(payload["owner_id"]) not in (int,)
                    or payload["owner_id"] != -int(self.platform.channel_id)
                )
            ):
                raise ValueError
            value = payload["post_id"]
            if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
                raise ValueError
            mark(Mark.SHAPE_OK | Mark.OK)
            return value
        except (ValueError, KeyError, TypeError):
            return None

    async def _wall_post(
        self,
        client: httpx.AsyncClient,
        text: str,
        attachment: str | None,
        *,
        guid: str | None = None,
    ) -> PublishResult:
        value = await self._wall_once(client, text, attachment, guid=guid)
        if isinstance(value, VKRejection):
            return self._failed(self._vk_error({"error": {"error_code": value.code}}))
        if value is None:
            return PublishResult(
                platform="vk",
                channel_id=self.platform.channel_id,
                success=False,
                unknown_outcome=True,
                error="VK publication outcome is unknown: invalid response",
            )
        post_id = str(value)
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
