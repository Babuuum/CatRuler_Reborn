"""Role-scoped VK wire and candidate admission for an explicitly armed run."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field
from hmac import compare_digest
from time import time
from urllib.parse import parse_qsl

import httpx
from cryptography.fernet import Fernet
from sqlalchemy import select, text

from app.core.db.models.models import Channel, PlatformEnum, VKChannelConfig
from app.core.services.posters.vk_auth import (
    TOKEN_PATTERN,
    trusted_upload_url,
    verify_photo_rights,
)

from .photo_broker import BrokerPhotoSource
from .photo_grant_candidate import Active, Directory, Scope, _read
from .vk_contract import Observation, PhotoRef, positive

_PHOTO_HOST = "api.vk.ru"
_WALL_HOST = "api.vk.com"
_VERSION = "5.199"
_MAX_RESPONSE = 1024 * 1024


class VKRoleError(Exception):
    pass


def check(ok):
    if not ok:
        raise VKRoleError("scoped_vk_role_denied")


@dataclass(frozen=True, repr=False)
class RoleSecret:
    source: str
    secret: str = field(repr=False)


@dataclass(frozen=True, repr=False)
class PhotoRole(RoleSecret):
    still_current: Callable[[], bool] = field(repr=False)
    scope: Scope = field(repr=False)


@dataclass(frozen=True, repr=False)
class VerifiedReadRole(RoleSecret):
    group: int
    anchor: int
    valid_until: int

    def current(self, group, now):
        return (
            positive(self.group)
            and self.group == group
            and positive(self.anchor)
            and type(self.valid_until) in (int,)
            and now < self.valid_until
        )


def role_secret(value, source, *, photo=False):
    check(
        type(value) in ((PhotoRole,) if photo else (RoleSecret, VerifiedReadRole))
        and value.source == source
        and type(value.secret) in (str,)
        and TOKEN_PATTERN.fullmatch(value.secret)
        and (not photo or value.still_current() is True)
    )
    return value.secret


class ScopedCommunity:
    """Existing encrypted channel field; exact owner/channel/group before decryption."""

    def __init__(self, sessions, key, *, owner, channel, group, source, view=False):
        self._sessions, self._key = sessions, key
        self._view = view
        self._owner, self._channel, self._group, self._source = (
            owner,
            channel,
            group,
            source,
        )

    async def __call__(self):
        try:
            async with self._sessions() as session:
                if self._view:
                    result = await session.execute(
                        text(
                            """
                        SELECT id,user_id,platform,is_active,group_id,channel_id,ciphertext
                        FROM catruler_scope.vk_publication_channel
                        WHERE id=:id AND user_id=:owner AND platform='vk' AND is_active
                          AND group_id=:group AND channel_id=:id
                    """
                        ),
                        dict(
                            id=self._channel, owner=self._owner, group=str(self._group)
                        ),
                    )
                    row = result.one_or_none()
                    check(
                        row is not None
                        and tuple(row[:6])
                        == (
                            self._channel,
                            self._owner,
                            "vk",
                            True,
                            str(self._group),
                            self._channel,
                        )
                    )
                    ciphertext = row[6]
                else:
                    result = await session.execute(
                        select(VKChannelConfig._community_token)
                        .select_from(Channel)
                        .join(VKChannelConfig, VKChannelConfig.channel_id == Channel.id)
                        .where(
                            Channel.id == self._channel,
                            Channel.user_id == self._owner,
                            Channel.platform == PlatformEnum.vk,
                            Channel.is_active.is_(True),
                            VKChannelConfig.group_id == str(self._group),
                        )
                    )
                    ciphertext = result.scalar_one_or_none()
                check(type(ciphertext) in (str,) and bool(ciphertext))
            # Same existing storage format with explicitly injected key; no settings singleton.
            token = Fernet(self._key).decrypt(ciphertext.encode()).decode()
            return RoleSecret(self._source, token)
        except Exception:
            raise VKRoleError("community_role_unavailable") from None


class CandidatePhoto:
    """Designated file remains read-only. Only a scoped verified snapshot is pinned."""

    def __init__(self, directory, scope, source, verify, clock=time):
        check(
            type(directory) in (Directory, BrokerPhotoSource) and type(scope) is Scope
        )
        self.directory, self.scope, self.source = directory, scope, source
        self._verify, self._clock = verify, clock
        self._lock = asyncio.Lock()
        self._active = None
        self._operation_deadline = None

    def _still_current(self, snapshot, expires):
        try:
            if type(self.directory) is BrokerPhotoSource:
                return self._clock() < expires and self.directory.current()
            current = _read(self.directory, live_vk_token=True)
            return (
                self._clock() < expires
                and current is not None
                and current.version == snapshot.version
                and compare_digest(
                    current.secret._for_scoped_verification(),
                    snapshot.secret._for_scoped_verification(),
                )
            )
        except Exception:
            return False

    async def resolve(self, state, *, operation_deadline, initial=False):
        async with self._lock:
            try:
                now = self._clock()
                check(type(operation_deadline) in (int,) and now < operation_deadline)
                if (
                    self._active
                    and self._active.still_current()
                    and state in (Active.GOOD, Active.ABSENT)
                ):
                    if self._operation_deadline == operation_deadline:
                        return self._active
                    old = self._active
                    return PhotoRole(
                        old.source,
                        old.secret,
                        lambda: self._clock() < operation_deadline
                        and old.still_current(),
                        old.scope,
                    )
                if state not in (Active.EXPIRED, Active.DENIED) and not (
                    state is Active.ABSENT and initial is True
                ):
                    return None
                self._active = None
                brokered = type(self.directory) is BrokerPhotoSource
                snapshot = (
                    self.directory.snapshot()
                    if brokered
                    else _read(self.directory, live_vk_token=True)
                )
                check(
                    snapshot is not None
                    and self._still_current(snapshot, operation_deadline)
                )
                token = (
                    snapshot if brokered else snapshot.secret._for_scoped_verification()
                )
                async with asyncio.timeout(min(30, operation_deadline - now)):
                    proof = await self._verify(self.scope, token)
                check(
                    type(proof) is Scope
                    and proof == self.scope
                    and self._still_current(snapshot, operation_deadline)
                )
                until = min(operation_deadline, self._clock() + 300)
                self._operation_deadline = operation_deadline
                self._active = PhotoRole(
                    self.source,
                    token,
                    lambda: self._still_current(snapshot, until),
                    self.scope,
                )
                return self._active
            except Exception:
                return None


class VKPhotoVerifier:
    """Uses the established identity + photo-capability check, never photo upload."""

    def __init__(self, transport_factory=None):
        self._transport_factory = transport_factory

    def _verify(self, scope, token):
        factory = self._transport_factory or (
            lambda: httpx.HTTPTransport(retries=0, verify=True, trust_env=False)
        )
        with httpx.Client(
            transport=factory(),
            trust_env=False,
            follow_redirects=False,
            timeout=httpx.Timeout(10, connect=5),
        ) as client:
            verify_photo_rights(
                client, token, scope.account, str(scope.group), api_domain=_PHOTO_HOST
            )
        return scope

    async def __call__(self, scope, token):
        return await asyncio.to_thread(self._verify, scope, token)


async def _bounded_response(response):
    try:
        check(not response.headers.get("content-encoding"))
        if response.is_stream_consumed:
            body = response.content
        else:
            body = bytearray()
            async for chunk in response.aiter_raw():
                check(len(body) + len(chunk) <= _MAX_RESPONSE)
                body.extend(chunk)
        check(len(body) <= _MAX_RESPONSE)
        return httpx.Response(
            response.status_code, headers=response.headers, content=bytes(body)
        )
    finally:
        await response.aclose()


def _endpoint(host, method):
    return httpx.URL(f"https://{host}/method/{method}")


def _token_form(request):
    check(request.headers.get("content-type") == "application/x-www-form-urlencoded")
    form = parse_qsl(
        request.content.decode("ascii"), strict_parsing=True, max_num_fields=16
    )
    check(len(form) == len(dict(form)))
    return dict(form)


class BoundVKTransport(httpx.AsyncBaseTransport):
    """No other methods, proxy, redirects, or ungranted upload destinations."""

    def __init__(
        self,
        group,
        photo,
        wall,
        transport_factory,
        current,
        reader_current=lambda: True,
    ):
        check(
            positive(group) and photo and wall and photo != wall and callable(current)
        )
        self._group, self._photo, self._wall = str(group), photo, wall
        self._transport_factory, self._current = transport_factory, current
        self._reader_current = reader_current
        self._transport = None
        self._upload = None

    def matches(self, platform):
        return (
            platform.channel_id == self._group
            and platform.photo_token == self._photo
            and platform.token == self._wall
            and platform.vk_id_photo_api is True
        )

    async def handle_async_request(self, request):
        check(
            request.method == "POST"
            and request.url.scheme == "https"
            and not request.url.userinfo
            and not request.url.fragment
            and not request.headers.get("authorization")
            and self._current() is True
        )
        grant = request.url == _endpoint(_PHOTO_HOST, "photos.getWallUploadServer")
        save = request.url == _endpoint(_PHOTO_HOST, "photos.saveWallPhoto")
        wall = request.url == _endpoint(_WALL_HOST, "wall.post")
        if grant or save or wall:
            form = _token_form(request)
            check(form.get("access_token") == (self._wall if wall else self._photo))
            check(form.get("v") == _VERSION)
            if wall:
                check(self._reader_current() is True)
                check(
                    form.get("owner_id") == "-" + self._group
                    and form.get("from_group") == "1"
                )
            else:
                check(form.get("group_id") == self._group)
            self._upload = None
        else:
            check(
                self._upload is not None
                and request.url == self._upload
                and request.headers.get("content-type", "").startswith(
                    "multipart/form-data;"
                )
            )
            self._upload = None
        request.headers["accept-encoding"] = "identity"
        if self._transport is None:
            self._transport = self._transport_factory()
        response = await _bounded_response(
            await self._transport.handle_async_request(request)
        )
        if grant and response.status_code == 200:
            try:
                url = response.json()["response"]["upload_url"]
                if trusted_upload_url(url):
                    parsed = httpx.URL(url)
                    if (
                        parsed.host not in (_PHOTO_HOST, _WALL_HOST)
                        and parsed.path.startswith("/")
                        and not parsed.fragment
                        and not parsed.path.startswith("/method/")
                    ):
                        self._upload = parsed
            except (KeyError, ValueError, TypeError):
                pass
        return response

    async def aclose(self):
        if self._transport is not None:
            await self._transport.aclose()


class WallRead:
    """Separate exact-ID role, no wall search, no mutation."""

    def __init__(self, group, secret, transport_factory, clock, current=None):
        self._group, self._secret = group, secret
        self._transport_factory, self._clock = transport_factory, clock
        self._current = current

    async def _record(self, owner, post):
        check(type(owner) in (int,) and owner == -self._group and positive(post))
        check(self._current is None or self._current() is True)
        transport = self._transport_factory()

        async def bounded(req):
            check(self._current is None or self._current() is True)
            return await _bounded_response(await transport.handle_async_request(req))

        try:
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(bounded),
                trust_env=False,
                follow_redirects=False,
                timeout=httpx.Timeout(10, connect=5),
            ) as client:
                response = await client.post(
                    _endpoint(_WALL_HOST, "wall.getById"),
                    headers={"accept-encoding": "identity"},
                    data={
                        "posts": f"{owner}_{post}",
                        "access_token": self._secret,
                        "v": _VERSION,
                    },
                )
            check(self._current is None or self._current() is True)
            check(response.status_code == 200)
            result = response.json()
            check(type(result) in (dict,) and set(result) == {"response"})
            posts = result["response"]
            if type(posts) in (dict,):
                posts = posts["items"]
            check(type(posts) in (list,) and len(posts) == 1)
            item = posts[0]
            check(
                type(item["owner_id"]) in (int,)
                and item["owner_id"] == owner
                and type(item["id"]) in (int,)
                and item["id"] == post
                and type(item.get("is_deleted", 0)) in (int,)
                and item.get("is_deleted", 0) == 0
                and type(item.get("is_archived", 0)) in (bool, int)
                and item.get("is_archived", 0) in (False, 0)
                and type(item.get("text")) in (str,)
            )
            return item
        except Exception:
            raise VKRoleError("independent_wall_read_unverified") from None
        finally:
            await transport.aclose()

    async def probe(self, post):
        await self._record(-self._group, post)

    async def __call__(self, owner, post, invocation=None):
        try:
            item = await self._record(owner, post)
            attachments = item["attachments"]
            check(
                type(attachments) in (list,)
                and len(attachments) == 4
                and all(a["type"] == "photo" for a in attachments)
            )
            refs = tuple(
                PhotoRef(a["photo"]["owner_id"], a["photo"]["id"]) for a in attachments
            )
            check(len(set(refs)) == 4)
            return Observation(
                owner, post, self._clock(), True, refs, item["text"], invocation
            )
        except Exception:
            raise VKRoleError("independent_wall_read_unverified") from None
