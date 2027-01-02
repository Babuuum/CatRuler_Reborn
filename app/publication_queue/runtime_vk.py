"""Role-scoped VK wire and candidate admission for an explicitly armed run."""

import asyncio
import json
import math
import re
import sys
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from hmac import compare_digest
from time import monotonic, time
from urllib.parse import parse_qsl

import httpx
from cryptography.fernet import Fernet
from sqlalchemy import select, text

from app.core.db.models.models import Channel, PlatformEnum, VKChannelConfig
from app.core.services.posters.vk_auth import (
    TOKEN_PATTERN,
    VKAuthError,
    trusted_upload_url,
    verify_photo_rights_async,
)

from . import vk_identity, vk_temp
from .photo_broker import BrokerPhotoSource
from .photo_grant_candidate import Active, Directory, Scope, _read
from .vk_contract import Observation, PhotoRef, positive
from .vk_diagnostics import (
    Guard,
    Mark,
    denied,
    failed,
    mark,
    observe_vk_error,
    temp_body,
    temp_grant_armed,
)

_PHOTO_HOST = "api.vk.ru"
_WALL_HOST = "api.vk.com"
_VERSION = "5.199"
_MAX_RESPONSE = 1024 * 1024


class VKRoleError(Exception):
    pass


class AuthAdmissionError(VKRoleError):
    """Fixed vocabulary only; never retain remote bodies or exception text."""

    def __init__(self, role, reason):
        if role not in {"photo", "reader", "community"} or reason not in {
            "denied",
            "transport",
            "format",
            "config",
            "stale",
            "principal",
            "rights",
            "remote",
            "timeout",
        }:
            raise ValueError("invalid admission diagnostic")
        self.role, self.reason = role, reason
        super().__init__(f"auth_{role}_{reason}")


class CommunityAuthProbe:
    """Read-only principal and named-rights proof, not publication authority.

    The caller must supply reviewed applicable permission names. No mask bits
    are inferred. An own-token lookup without identifiers must establish the
    principal independently; unsupported or unknown reply shapes fail closed.
    This helper deliberately has no upload, wall, provider or billing method.
    """

    def __init__(self, group, permissions, transport_factory, current):
        if not (
            positive(group)
            and type(permissions) in (frozenset,)
            and permissions
            and all(type(name) in (str,) and name for name in permissions)
            and callable(transport_factory)
            and callable(current)
        ):
            raise AuthAdmissionError("community", "config")
        self._group = group
        self._permissions = permissions
        self._transport_factory = transport_factory
        self._current = current

    def _fresh(self):
        if self._current() is not True:
            raise AuthAdmissionError("community", "stale")

    async def verify(self, role, source, *, seconds):
        """Bound the entire proof, including both calls and transport closure."""
        try:
            if type(seconds) not in (int, float) or not 0 < seconds <= 10:
                raise AuthAdmissionError("community", "config")
            token = role_secret(role, source)
            self._fresh()
            async with asyncio.timeout(seconds):
                async with httpx.AsyncClient(
                    transport=self._transport_factory(),
                    trust_env=False,
                    follow_redirects=False,
                    timeout=httpx.Timeout(10, connect=5),
                ) as client:

                    async def call(method):
                        self._fresh()
                        async with client.stream(
                            "POST",
                            _endpoint(_WALL_HOST, method),
                            headers={"accept-encoding": "identity"},
                            data={"access_token": token, "v": _VERSION},
                        ) as response:
                            if response.status_code != 200:
                                raise AuthAdmissionError("community", "transport")
                            body = bytearray()
                            async for chunk in response.aiter_bytes():
                                if len(body) + len(chunk) > _MAX_RESPONSE:
                                    raise AuthAdmissionError("community", "format")
                                body.extend(chunk)
                        self._fresh()

                        def unique(pairs):
                            result = {}
                            for key, value in pairs:
                                if key in result:
                                    raise AuthAdmissionError("community", "format")
                                result[key] = value
                            return result

                        data = json.loads(body, object_pairs_hook=unique)
                        if type(data) not in (dict,):
                            raise AuthAdmissionError("community", "format")
                        if "error" in data:
                            error = data["error"]
                            if (
                                data.keys() != {"error"}
                                or type(error) not in (dict,)
                                or type(error.get("error_code")) not in (int,)
                            ):
                                raise AuthAdmissionError("community", "format")
                            raise AuthAdmissionError(
                                "community",
                                "denied" if error["error_code"] == 5 else "remote",
                            )
                        if data.keys() != {"response"}:
                            raise AuthAdmissionError("community", "format")
                        return data["response"]

                    groups = await call("groups.getById")
                    # v5.199 container only. Never accept a requested-group echo
                    # as evidence of which community owns this token.
                    if type(groups) not in (dict,) or type(
                        groups.get("groups")
                    ) not in (list,):
                        raise AuthAdmissionError("community", "format")
                    groups = groups["groups"]
                    if not (
                        len(groups) == 1
                        and type(groups[0]) in (dict,)
                        and type(groups[0].get("id")) in (int,)
                        and groups[0]["id"] == self._group
                    ):
                        raise AuthAdmissionError("community", "principal")
                    rights = await call("groups.getTokenPermissions")
                    if not (
                        type(rights) in (dict,)
                        and type(rights.get("mask")) in (int,)
                        and rights["mask"] >= 0
                        and type(rights.get("permissions")) in (list,)
                    ):
                        raise AuthAdmissionError("community", "format")
                    named = {}
                    for item in rights["permissions"]:
                        if not (
                            type(item) in (dict,)
                            and item.keys() == {"name", "setting"}
                            and type(item["name"]) in (str,)
                            and item["name"]
                            and item["name"] not in named
                            and type(item["setting"]) in (int,)
                            and item["setting"] >= 0
                        ):
                            raise AuthAdmissionError("community", "format")
                        named[item["name"]] = item["setting"]
                    if not all(named.get(name, 0) > 0 for name in self._permissions):
                        raise AuthAdmissionError("community", "rights")
                    for name in self._permissions:
                        setting = named[name]
                        if setting > 1 and (
                            setting & (setting - 1)
                            or rights["mask"] & setting != setting
                        ):
                            raise AuthAdmissionError("community", "rights")
                self._fresh()
        except AuthAdmissionError:
            raise
        except (TimeoutError, httpx.TimeoutException):
            raise AuthAdmissionError("community", "timeout") from None
        except httpx.HTTPError:
            raise AuthAdmissionError("community", "transport") from None
        except (ValueError, TypeError, KeyError, UnicodeError):
            raise AuthAdmissionError("community", "format") from None
        except VKRoleError:
            raise AuthAdmissionError("community", "config") from None


def check(ok, *, guard=Guard.NONE):
    if not ok:
        denied(guard)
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
            except VKAuthError as exc:
                denied = exc.args in (
                    ("users.get: VK error 5",),
                    ("photos.getWallUploadServer: VK error 5",),
                    ("photos.getAlbums: VK error 5",),
                    ("photos.getUploadServer: VK error 5",),
                )
                raise AuthAdmissionError(
                    "photo", "denied" if denied else "remote"
                ) from None
            except Exception:
                return None


class VKPhotoVerifier:
    """Uses the established identity + photo-capability check, never photo upload."""

    def __init__(self, transport_factory=None, *, album_id=None):
        self._transport_factory = transport_factory
        self._album_id = album_id

    async def __call__(self, scope, token):
        factory = self._transport_factory or (
            lambda: httpx.AsyncHTTPTransport(retries=0, verify=True, trust_env=False)
        )
        async with httpx.AsyncClient(
            transport=factory(),
            trust_env=False,
            follow_redirects=False,
            timeout=httpx.Timeout(10, connect=5),
        ) as client:
            kwargs = {"api_domain": _PHOTO_HOST}
            if self._album_id is not None:
                kwargs["album_id"] = self._album_id
            await verify_photo_rights_async(
                client, token, scope.account, str(scope.group), **kwargs
            )
        return scope


class _CloseObserver(httpx.AsyncByteStream):
    def __init__(self, stream, *, bounded=False, close_until=None):
        self.stream = stream
        self.bounded = bounded
        self.close_until = close_until
        self.close_failed = False
        self.closed = False

    def __aiter__(self):
        return self.stream.__aiter__()

    async def aclose(self):
        try:
            if not self.bounded:
                await self.stream.aclose()
            else:
                await vk_temp.bounded_close(self.stream.aclose, self.close_until)
        except BaseException as exc:
            self.close_failed = True
            mark(Mark.CLOSE_FAILED)
            failed(exc)
            raise
        self.closed = True
        mark(Mark.CLOSE_OK)


async def _bounded_response(
    response, ticket=None, *, close_only=False, close_until=None
):
    bounded = ticket is not None or close_only
    close_until = ticket.close_until if ticket is not None else close_until
    stream = response.stream
    observer = (
        _CloseObserver(stream, bounded=bounded, close_until=close_until)
        if isinstance(stream, httpx.AsyncByteStream)
        else None
    )
    if observer is not None:
        response.stream = observer
    try:
        if ticket is not None:
            vk_temp.observe_headers(ticket, response)
        check(not response.headers.get("content-encoding"))
        mark(Mark.ENCODING_OK)
        if response.is_stream_consumed:
            body = response.content
        else:
            body = bytearray()
            size_denied = False
            try:
                async for chunk in response.aiter_raw():
                    size = len(body) + len(chunk)
                    size_denied = size > _MAX_RESPONSE
                    _check_size(size)
                    body.extend(chunk)
                if ticket is not None:
                    ticket.bits |= 2
            except BaseException as exc:
                if not size_denied and not (observer and observer.close_failed):
                    mark(Mark.STREAM_FAILED)
                    failed(exc)
                raise
        _check_size(len(body))
        mark(Mark.BODY_OK)
        temp_body(body)
        return httpx.Response(
            response.status_code, headers=response.headers, content=bytes(body)
        )
    finally:
        primary = sys.exception()
        try:
            if not bounded:
                await response.aclose()
            else:
                await vk_temp.bounded_close(response.aclose, close_until)
            if (
                ticket is not None
                and observer is not None
                and observer.closed
                and not observer.close_failed
            ):
                ticket.bits |= 4
        except BaseException as exc:
            mark(Mark.CLOSE_FAILED)
            failed(exc)
            if not bounded or primary is None:
                raise
        finally:
            if observer is not None:
                response.stream = stream


def _check_size(size):
    if size > _MAX_RESPONSE:
        mark(Mark.SIZE_DENIED)
    check(size <= _MAX_RESPONSE)


def _endpoint(host, method):
    return httpx.URL(f"https://{host}/method/{method}")


def _token_form(request):
    mark(Mark.FORM)
    check(request.headers.get("content-type") == "application/x-www-form-urlencoded")
    form = parse_qsl(
        request.content.decode("ascii"), strict_parsing=True, max_num_fields=16
    )
    check(len(form) == len(dict(form)))
    mark(Mark.FORM_OK)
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
        *,
        blank_until=None,
        close_until=None,
        clock=lambda: datetime.now(UTC),
        reuse_authority=None,
        album_id=None,
        photo_account=None,
    ):
        check(
            positive(group)
            and photo
            and wall
            and photo != wall
            and callable(current)
            and (album_id is None or type(album_id) in (int,) and 0 < album_id < 2**63)
            and (album_id is None or reuse_authority is None)
            and (
                (album_id is None and photo_account is None)
                or (
                    album_id is not None
                    and type(photo_account) in (str,)
                    and re.fullmatch(r"[1-9][0-9]{0,18}", photo_account) is not None
                )
            )
        )
        self._group, self._photo, self._wall = str(group), photo, wall
        self._album_id = album_id
        self._photo_account = photo_account
        self._transport_factory, self._current = transport_factory, current
        self._reader_current = reader_current
        self._transport = None
        self._upload = None
        self._armed_urls = set()
        self._owned_gates = []
        self._owned_leaves = []
        self._shared_leaf = None
        self._blank_until = blank_until
        self._close_until = close_until
        self._clock = clock
        self._reuse_authority = reuse_authority

    @property
    def album_id(self):
        return self._album_id

    def album_blank_identity(self, response):
        # The observed album upload response has exactly these five keys.
        # Compare integer metadata to the already protected route, not a hint
        # from a response or from a new configuration.
        return (
            self._album_id is not None
            and type(response) in (dict,)
            and set(response) == {"aid", "gid", "photos_list", "server", "hash"}
            and type(response["aid"]) in (int,)
            and type(response["gid"]) in (int,)
            and response["aid"] == self._album_id
            and response["gid"] == int(self._group)
        )

    def bind_reuse_payload(self, intent, payload):
        if self._reuse_authority is not None:
            self._reuse_authority.bind_payload(intent, payload)

    def blank_retry_ready(self, lease):
        try:
            now = asyncio.get_running_loop().time()
            return (
                type(self._blank_until) in (float,)
                and math.isfinite(self._blank_until)
                and now + 18 < self._blank_until
                and self._clock() + timedelta(seconds=18) < lease.until
            )
        except Exception:
            return False

    def _temp_leaf(self, gate, inner, *, dedicated):
        if dedicated:
            if not (
                any(gate is x for x in self._owned_gates)
                and inner is not self._shared_leaf
                and all(inner is not x for x in self._owned_leaves)
            ):
                raise vk_temp.AliasError("temporary transport alias")
            self._owned_leaves.append(inner)
        else:
            if not (
                all(inner is not x for x in self._owned_leaves)
                and (self._shared_leaf is None or self._shared_leaf is inner)
            ):
                raise vk_temp.AliasError("shared transport alias")
            self._shared_leaf = inner

    def matches(self, platform):
        return (
            platform.channel_id == self._group
            and platform.photo_token == self._photo
            and platform.token == self._wall
            and platform.vk_id_photo_api is True
            and platform.photo_album_id == self.album_id
        )

    async def handle_async_request(self, request):
        ticket = vk_temp.current()
        if ticket is not None:
            check(ticket.bound is self)
        mark(Mark.BOUND)
        check(
            request.method == "POST"
            and request.url.scheme == "https"
            and not request.url.userinfo
            and not request.url.fragment
            and not request.headers.get("authorization")
        )
        check(self._current() is True, guard=Guard.STALE_CURRENT)
        album = self.album_id is not None
        grant = request.url == _endpoint(
            _PHOTO_HOST,
            "photos.getUploadServer" if album else "photos.getWallUploadServer",
        )
        save = request.url == _endpoint(
            _PHOTO_HOST, "photos.save" if album else "photos.saveWallPhoto"
        )
        wall = request.url == _endpoint(_WALL_HOST, "wall.post")
        if ticket is not None:
            check(not (save or wall))
            check(ticket.phase == ("" if grant else "grant_ready"))
        if grant or save or wall:
            form = _token_form(request)
            check(form.get("access_token") == (self._wall if wall else self._photo))
            check(form.get("v") == _VERSION)
            if wall:
                check(self._reader_current() is True, guard=Guard.STALE_CURRENT)
                check(
                    form.get("owner_id") == "-" + self._group
                    and form.get("from_group") == "1"
                )
            else:
                check(form.get("group_id") == self._group)
                check(form.get("album_id") == (str(self.album_id) if album else None))
            self._upload = None
        else:
            check(
                self._upload is not None and request.url == self._upload,
                guard=Guard.UPLOAD_CAPABILITY,
            )
            check(
                request.headers.get("content-type", "").startswith(
                    "multipart/form-data;"
                ),
                guard=Guard.NON_MULTIPART,
            )
            if ticket is not None:
                check(
                    ticket.grant_fresh
                    and ticket.grant_url == request.url
                    and (not ticket.blank_successor() or ticket.grant_clear),
                    guard=Guard.UPLOAD_CAPABILITY,
                )
                ticket.format = await vk_temp.multipart_format(
                    request,
                    ticket.lease.attempt.material.frames[ticket.intent.ordinal - 1],
                    album=album,
                )
                check(ticket.format in (1, 2), guard=Guard.NON_MULTIPART)
                ticket.bits |= 16
            self._upload = None
        mark(Mark.BOUND_OK)
        request.headers["accept-encoding"] = "identity"
        upload = not (grant or save or wall)
        if upload and ticket is not None:
            # One upload-only wrapper; retain identities to reject recycled wrappers
            # or underlying leaves, even after their close.
            owned = self._transport_factory()
            check(
                owned is not self._transport
                and all(owned is not x for x in self._owned_gates)
            )
            self._owned_gates.append(owned)
            ticket.begin(owned, request, "upload")
            mark(Mark.DELEGATE)
            try:
                response = await _bounded_response(
                    await owned.handle_async_request(request), ticket
                )
            finally:
                primary = sys.exception()
                try:
                    await vk_temp.bounded_close(owned.aclose, ticket.close_until)
                except BaseException as exc:
                    failed(exc)
                    if primary is None:
                        raise
                else:
                    ticket.bits |= 8
                    ticket.shape((0, 0, 0, 0, 0), 0)
            ticket.response = response
            ticket.phase = "upload_complete"
        else:
            if self._transport is None:
                self._transport = self._transport_factory()
                check(all(self._transport is not x for x in self._owned_gates))
            if ticket is not None and grant:
                ticket.begin(self._transport, request, "grant")
            mark(Mark.DELEGATE)
            response = await _bounded_response(
                await self._transport.handle_async_request(request),
                close_only=bool(
                    ticket is not None and grant and ticket.blank_successor()
                ),
                close_until=ticket.close_until if ticket is not None else None,
            )
        if grant and response.status_code == 200:
            try:
                grant_body = response.json()["response"]
                url = grant_body["upload_url"]
                if album and (
                    type(grant_body.get("album_id")) not in (int,)
                    or grant_body["album_id"] != self.album_id
                    or type(grant_body.get("user_id")) not in (int,)
                    or str(grant_body["user_id"]) != self._photo_account
                    or (
                        "group_id" in grant_body
                        and (
                            type(grant_body["group_id"]) not in (int,)
                            or str(grant_body["group_id"]) != self._group
                        )
                    )
                ):
                    return response
                if trusted_upload_url(url):
                    parsed = httpx.URL(url)
                    if (
                        parsed.host not in (_PHOTO_HOST, _WALL_HOST)
                        and parsed.path.startswith("/")
                        and not parsed.fragment
                        and not parsed.path.startswith("/method/")
                    ):
                        self._upload = parsed
                        if ticket is not None:
                            ticket.grant_url = parsed
                            ticket.grant_clear = vk_temp.grant_headers_clear(response)
                            ticket.grant_fresh = parsed not in self._armed_urls
                            self._armed_urls.add(parsed)
                            ticket.phase = "grant_ready"
                        mark(Mark.GRANT_ARMED)
                        temp_grant_armed(parsed)
            except (KeyError, ValueError, TypeError):
                pass
        return response

    async def aclose(self):
        try:
            if self._transport is not None:
                await self._transport.aclose()
        finally:
            self._armed_urls.clear()
            self._owned_gates.clear()
            self._owned_leaves.clear()
            self._shared_leaf = None


class WallRead:
    """Separate exact-ID role, no wall search, no mutation."""

    def __init__(self, group, secret, transport_factory, clock, current=None):
        self._group, self._secret = group, secret
        self._transport_factory, self._clock = transport_factory, clock
        self._current = current

    async def _record(self, owner, post):
        check(type(owner) in (int,) and owner == -self._group and positive(post))
        check(
            self._current is None or self._current() is True, guard=Guard.STALE_CURRENT
        )
        transport = self._transport_factory()

        async def bounded(req):
            mark(Mark.BOUND)
            check(
                self._current is None or self._current() is True,
                guard=Guard.STALE_CURRENT,
            )
            mark(Mark.BOUND_OK)
            mark(Mark.DELEGATE)
            return await _bounded_response(await transport.handle_async_request(req))

        try:
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(bounded),
                trust_env=False,
                follow_redirects=False,
                timeout=httpx.Timeout(10, connect=5),
            ) as client:
                mark(Mark.CLIENT)
                response = await client.post(
                    _endpoint(_WALL_HOST, "wall.getById"),
                    headers={"accept-encoding": "identity"},
                    data={
                        "posts": f"{owner}_{post}",
                        "access_token": self._secret,
                        "v": _VERSION,
                    },
                )
            check(
                self._current is None or self._current() is True,
                guard=Guard.STALE_CURRENT,
            )
            check(response.status_code == 200)
            result = response.json()
            mark(Mark.JSON_OK)
            if type(result) in (dict,) and result.keys() == {"error"}:
                error = result["error"]
                if (
                    type(error) in (dict,)
                    and error.keys() <= {"error_code", "error_msg"}
                    and type(error.get("error_msg", "")) in (str,)
                ):
                    observe_vk_error(error.get("error_code"))
                    if (
                        type(error.get("error_code")) in (int,)
                        and error["error_code"] == 5
                    ):
                        raise AuthAdmissionError("reader", "denied") from None
            check(type(result) in (dict,) and set(result) == {"response"})
            posts = result["response"]
            if type(posts) in (dict,):
                posts = posts["items"]
            check(type(posts) in (list,) and len(posts) == 1)
            item = posts[0]
            check(type(item["owner_id"]) in (int,) and item["owner_id"] == owner)
            mark(Mark.OWNER_OK)
            check(type(item["id"]) in (int,) and item["id"] == post)
            mark(Mark.POST_OK)
            check(
                type(item.get("is_deleted", 0)) in (int,)
                and item.get("is_deleted", 0) == 0
                and type(item.get("is_archived", 0)) in (bool, int)
                and item.get("is_archived", 0) in (False, 0)
            )
            mark(Mark.VISIBLE)
            check(type(item.get("text")) in (str,))
            return item
        except AuthAdmissionError:
            raise
        except Exception as exc:
            failed(exc)
            raise VKRoleError("independent_wall_read_unverified") from None
        finally:
            try:
                await transport.aclose()
            except BaseException as exc:
                mark(Mark.TRANSPORT_CLOSE_FAILED)
                failed(exc)
                raise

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
            mark(Mark.SHAPE_OK)
            return Observation(
                owner, post, self._clock(), True, refs, item["text"], invocation
            )
        except Exception:
            raise VKRoleError("independent_wall_read_unverified") from None

    async def read_identity(
        self, ticket, *, wall_clock=lambda: datetime.now(UTC), mono_clock=monotonic
    ):
        """One exact known-ID read, with positive private transport receipt.

        Never maps an apparent VK attachment count to content equivalence.
        Legacy V3 verification marks are not used as authority here.
        """
        known = ticket.known
        started = wall_clock()
        start_mono = mono_clock()
        refs = provider_date = None
        transport = None
        try:
            check(ticket.read_start_at <= started < ticket.deadline)
            check(known.attempt.group == self._group and positive(known.post))
            check(
                self._current is not None and self._current() is True,
                guard=Guard.STALE_CURRENT,
            )
            transport = self._transport_factory()
            with vk_identity.read_scope(ticket, transport, wall_clock, self._current):
                try:
                    async with asyncio.timeout_at(
                        min(asyncio.get_running_loop().time() + 15, ticket.close_until)
                    ):
                        request = httpx.Request(
                            "POST",
                            _endpoint(_WALL_HOST, "wall.getById"),
                            headers={"accept-encoding": "identity"},
                            data={
                                "posts": f"-{self._group}_{known.post}",
                                "access_token": self._secret,
                                "v": _VERSION,
                            },
                        )
                        check(self._current() is True, guard=Guard.STALE_CURRENT)
                        response = await transport.handle_async_request(request)
                        check(isinstance(response, httpx.Response))
                        body = await _bounded_identity_response(
                            response, ticket.close_until
                        )
                        ticket.response_complete = True
                        check(response.status_code == 200)
                        refs, provider_date = _parse_identity_wall(body, known)
                finally:
                    await vk_temp.bounded_close(transport.aclose, ticket.close_until)
                    ticket.transport_closed = True
                    ticket.role_current = self._current() is True
                check(ticket.role_current, guard=Guard.STALE_CURRENT)
        except Exception as exc:
            failed(exc)
            refs = provider_date = None
        # asyncio.CancelledError intentionally escapes; do not record a fake read.
        return vk_identity.complete(
            ticket,
            started=started,
            finished=wall_clock(),
            elapsed=mono_clock() - start_mono,
            refs=refs,
            provider_date=provider_date,
        )


async def _bounded_identity_response(response, close_until):
    iterator = None
    try:
        # The real inner leaf must supply a fresh streaming response; do not
        # accept an already consumed in-memory response as transport evidence.
        check(
            not response.is_stream_consumed
            and isinstance(response.stream, httpx.AsyncByteStream)
        )
        check(not response.headers.get("content-encoding"))
        lengths = response.headers.get_list("content-length")
        transfers = response.headers.get_list("transfer-encoding")
        check(
            (
                len(lengths) == 1
                and not transfers
                and lengths[0].isascii()
                and lengths[0].isdecimal()
                and 0 < int(lengths[0]) <= _MAX_RESPONSE
            )
            or (not lengths and transfers == ["chunked"])
        )

        # Consume the actual raw leaf stream; explicitly close its iterator
        # even on a body cap/error rather than abandoning a nested generator.
        iterator = response.stream.__aiter__()
        body = bytearray()
        async for chunk in iterator:
            check(type(chunk) in (bytes,))
            _check_size(len(body) + len(chunk))
            body.extend(chunk)
        check(not lengths or len(body) == int(lengths[0]))
    finally:
        primary = sys.exception()
        try:
            if iterator is not None and hasattr(iterator, "aclose"):
                await vk_temp.bounded_close(iterator.aclose, close_until)
        except BaseException:
            if primary is None:
                raise
        finally:
            # Even oversized or cancelled reads close the owned response;
            # cleanup errors can never authorize a positive observation.
            await vk_temp.bounded_close(response.aclose, close_until)
    check(response.is_closed)
    return bytes(body)


_IDENTITY_ENVELOPE_METADATA = frozenset({"feed_session_id", "reaction_sets"})
_MAX_IDENTITY_METADATA_BYTES = 256 * 1024
_MAX_IDENTITY_METADATA_DEPTH = 16


def _check_identity_envelope_metadata(envelope):
    # These are observed presentation metadata, not content evidence. Bound
    # their JSON representation and nesting; never interpret or store values.
    metadata = {k: envelope[k] for k in _IDENTITY_ENVELOPE_METADATA if k in envelope}
    pending = [(value, 1) for value in metadata.values()]
    while pending:
        value, depth = pending.pop()
        check(depth <= _MAX_IDENTITY_METADATA_DEPTH)
        if type(value) in (dict,):
            pending.extend((child, depth + 1) for child in value.values())
        elif type(value) in (list,):
            pending.extend((child, depth + 1) for child in value)
    check(
        len(
            json.dumps(
                metadata, ensure_ascii=False, allow_nan=False, separators=(",", ":")
            ).encode("utf-8")
        )
        <= _MAX_IDENTITY_METADATA_BYTES
    )


def _parse_identity_wall(raw, known):
    """New policy strict JSON/typed single post. Raw bytes never leave this seam."""

    def pairs(values):
        result = dict(values)
        check(len(result) == len(values))
        return result

    def constant(_):
        raise VKRoleError("scoped_vk_role_denied")

    check(type(raw) in (bytes,) and 0 < len(raw) <= _MAX_RESPONSE)
    obj = json.loads(
        raw.decode("utf-8"), object_pairs_hook=pairs, parse_constant=constant
    )
    check(type(obj) in (dict,) and set(obj) == {"response"})
    posts = obj["response"]
    if type(posts) in (dict,):
        # VK supports list or items envelope; never accept an error-bearing
        # or ambiguous wrapper simply because it also contains a plausible post.
        check(
            set(posts)
            <= {"items", "count", "profiles", "groups"} | _IDENTITY_ENVELOPE_METADATA
            and "items" in posts
        )
        _check_identity_envelope_metadata(posts)
        check(
            "count" not in posts
            or type(posts["count"]) in (int,)
            and posts["count"] == 1
        )
        check(
            all(
                key not in posts or type(posts[key]) in (list,)
                for key in ("profiles", "groups")
            )
        )
        posts = posts["items"]
    check(type(posts) in (list,) and len(posts) == 1 and type(posts[0]) in (dict,))
    item = posts[0]
    check(not item.keys() & {"error", "error_code", "error_msg", "response", "items"})
    check(
        type(item.get("owner_id")) in (int,)
        and item["owner_id"] == -known.attempt.group
    )
    check(type(item.get("id")) in (int,) and item["id"] == known.post)
    check(type(item.get("is_deleted", 0)) in (int,) and item.get("is_deleted", 0) == 0)
    check(
        type(item.get("is_archived", 0)) in (bool, int)
        and item.get("is_archived", 0) in (False, 0)
    )
    check(
        type(item.get("text")) in (str,)
        and item["text"] == known.attempt.material.caption
    )
    date = item.get("date")
    check(type(date) in (int,) and positive(date))
    photos = item.get("attachments")
    check(type(photos) in (list,) and len(photos) == 4)
    check(
        all(
            type(a) in (dict,)
            and a.get("type") == "photo"
            and type(a.get("photo")) in (dict,)
            for a in photos
        )
    )
    refs = tuple(
        PhotoRef(a["photo"].get("owner_id"), a["photo"].get("id")) for a in photos
    )
    check(len(set(refs)) == 4)
    return refs, date
