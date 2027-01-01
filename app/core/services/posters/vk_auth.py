"""Operator-owned VK photo authorization, bound to one CatRuler channel."""

import hmac
import json
import os
import re
import stat
import tempfile
import time
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlsplit
from uuid import UUID

import httpx
from cryptography.fernet import InvalidToken

from app.core.utils.crypto import decrypt, encrypt

OAUTH_HOSTS = {"oauth.vk.com", "oauth.vk.ru"}
CALLBACK = "https://oauth.vk.com/blank.html"
VERSION = "5.199"
MAX_TTL = 86_400
TOKEN_PATTERN = re.compile(r"[A-Za-z0-9._-]{20,1024}\Z")


class VKAuthError(ValueError):
    """Safe operator diagnostic that does not contain credentials."""


def positive_id(value: str) -> str:
    if not re.fullmatch(r"[1-9][0-9]{0,18}", value):
        raise VKAuthError("Invalid VK identifier")
    return value


def authorization_url(app_id: str, state: str) -> str:
    return "https://oauth.vk.com/authorize?" + urlencode(
        {
            "client_id": positive_id(app_id),
            "display": "page",
            "redirect_uri": CALLBACK,
            "scope": "photos",
            "response_type": "token",
            "v": VERSION,
            "state": state,
        }
    )


def parse_callback(url: str, state: str) -> tuple[str, str, int]:
    try:
        if len(url) > 4096:
            raise ValueError
        p = urlsplit(url.strip())
        if (
            p.scheme != "https"
            or p.netloc not in OAUTH_HOSTS
            or p.path != "/blank.html"
            or p.query
            or not p.fragment
        ):
            raise ValueError
        params = parse_qs(p.fragment, strict_parsing=True, max_num_fields=12)

        def one(name: str) -> str:
            [value] = params[name]
            return value

        if not hmac.compare_digest(one("state"), state):
            raise ValueError
        token = one("access_token")
        user_id = positive_id(one("user_id"))
        ttl = int(one("expires_in"))
        if not TOKEN_PATTERN.fullmatch(token) or not 1 <= ttl <= MAX_TTL:
            raise ValueError
    except (ValueError, KeyError, TypeError):
        raise VKAuthError(
            "Invalid or expired OAuth response; restart authorization"
        ) from None
    return token, user_id, ttl


def trusted_upload_url(value: object) -> bool:
    if not isinstance(value, str):
        return False
    try:
        p = urlsplit(value)
        host = p.hostname or ""
        return (
            p.scheme == "https"
            and not p.username
            and not p.password
            and p.port in (None, 443)
            and any(
                host == root or host.endswith("." + root)
                for root in ("vk.com", "vk.ru", "userapi.com", "vk-cdn.net")
            )
        )
    except ValueError:
        return False


def _photo_proof_requests(user_id, group_id, album_id, api_domain):
    """Single exact read-only proof protocol shared by synchronous and async callers."""
    if album_id is not None and (
        type(album_id) not in (int,) or not 0 < album_id < 2**63
    ):
        raise VKAuthError("Invalid VK album scope")
    if api_domain not in {"api.vk.com", "api.vk.ru"}:
        raise VKAuthError("Unsupported VK API domain")

    people = yield "users.get", {}
    if (
        not isinstance(people, list)
        or len(people) != 1
        or str(people[0]["id"]) != user_id
    ):
        raise VKAuthError("VK user does not match the authorized account")
    if album_id is None:
        response = yield "photos.getWallUploadServer", {"group_id": group_id}
    else:
        albums = yield "photos.getAlbums", {
            "owner_id": "-" + group_id,
            "album_ids": str(album_id),
        }
        if not (
            type(albums) in (dict,)
            and type(albums.get("count")) in (int,)
            and albums["count"] == 1
            and type(albums.get("items")) in (list,)
            and len(albums["items"]) == 1
            and type(albums["items"][0]) in (dict,)
        ):
            raise VKAuthError("VK album ownership unresolved")
        album = albums["items"][0]
        if not (
            type(album.get("id")) in (int,)
            and album["id"] == album_id
            and type(album.get("owner_id")) in (int,)
            and album["owner_id"] == -int(group_id)
        ):
            raise VKAuthError("VK album ownership mismatch")
        response = yield "photos.getUploadServer", {
            "group_id": group_id,
            "album_id": str(album_id),
        }
        if not (
            type(response) in (dict,)
            and type(response.get("album_id")) in (int,)
            and response["album_id"] == album_id
            and type(response.get("user_id")) in (int,)
            and str(response["user_id"]) == user_id
            and (
                "group_id" not in response
                or type(response["group_id"]) in (int,)
                and str(response["group_id"]) == group_id
            )
        ):
            raise VKAuthError("VK album upload grant mismatch")
    if not trusted_upload_url(response["upload_url"]):
        raise VKAuthError("VK did not provide a trusted photo upload address")


def _photo_proof_response(method, response, raw):
    if response.status_code != 200:
        raise VKAuthError(f"{method}: HTTP {response.status_code}")
    if raw is None:
        data = response.json()
    else:

        def unique(pairs):
            out = {}
            for key, value in pairs:
                if key in out:
                    raise VKAuthError("VK album proof duplicate key")
                out[key] = value
            return out

        data = json.loads(raw, object_pairs_hook=unique)
        if type(data) not in (dict,) or set(data) not in ({"response"}, {"error"}):
            raise VKAuthError("VK album proof envelope invalid")
    error = data.get("error")
    if isinstance(error, dict):
        code = error.get("error_code")
        raise VKAuthError(
            f"{method}: VK error {code if isinstance(code, int) and not isinstance(code, bool) else 'unknown'}"
        )
    return data["response"]


def verify_photo_rights(
    client: httpx.Client,
    token: str,
    user_id: str,
    group_id: str,
    *,
    api_domain: str = "api.vk.com",
    album_id: int | None = None,
) -> None:
    route = _photo_proof_requests(user_id, group_id, album_id, api_domain)
    try:
        method, params = next(route)
        while True:
            url = f"https://{api_domain}/method/{method}"
            form = {"v": VERSION, "access_token": token, **params}
            if album_id is None:
                result = _photo_proof_response(
                    method, client.post(url, data=form), None
                )
            else:
                with client.stream(
                    "POST", url, data=form, headers={"accept-encoding": "identity"}
                ) as response:
                    if response.status_code != 200:
                        raise VKAuthError(f"{method}: HTTP {response.status_code}")
                    raw = bytearray()
                    for chunk in response.iter_bytes():
                        if len(raw) + len(chunk) > 1024 * 1024:
                            raise VKAuthError("VK album proof response too large")
                        raw.extend(chunk)
                result = _photo_proof_response(method, response, raw)
            try:
                method, params = route.send(result)
            except StopIteration:
                return
    except (httpx.HTTPError, AttributeError, KeyError, TypeError, json.JSONDecodeError):
        raise VKAuthError("Could not verify VK photo authorization") from None


async def verify_photo_rights_async(
    client: httpx.AsyncClient,
    token: str,
    user_id: str,
    group_id: str,
    *,
    api_domain: str = "api.vk.com",
    album_id: int | None = None,
) -> None:
    """Cancellable queue proof; never leave an executor thread waiting on HTTP."""
    route = _photo_proof_requests(user_id, group_id, album_id, api_domain)
    try:
        method, params = next(route)
        while True:
            url = f"https://{api_domain}/method/{method}"
            form = {"v": VERSION, "access_token": token, **params}
            if album_id is None:
                response = await client.post(url, data=form)
                result = _photo_proof_response(method, response, None)
            else:
                async with client.stream(
                    "POST", url, data=form, headers={"accept-encoding": "identity"}
                ) as response:
                    if response.status_code != 200:
                        raise VKAuthError(f"{method}: HTTP {response.status_code}")
                    raw = bytearray()
                    async for chunk in response.aiter_bytes():
                        if len(raw) + len(chunk) > 1024 * 1024:
                            raise VKAuthError("VK album proof response too large")
                        raw.extend(chunk)
                result = _photo_proof_response(method, response, raw)
            try:
                method, params = route.send(result)
            except StopIteration:
                return
    except (httpx.HTTPError, AttributeError, KeyError, TypeError, json.JSONDecodeError):
        raise VKAuthError("Could not verify VK photo authorization") from None


def write_grant(
    path: Path, channel_id: UUID, group_id: str, token: str, expires_at: int
) -> None:
    if not path.is_absolute():
        raise VKAuthError("VK_PHOTO_AUTH_FILE must be an absolute path")
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    encrypted = encrypt(
        json.dumps(
            {
                "channel_id": str(channel_id),
                "group_id": group_id,
                "token": token,
                "expires_at": expires_at,
            }
        )
    )
    fd, temp = tempfile.mkstemp(prefix=".vk-auth-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as file:
            file.write(encrypted)
        os.replace(temp, path)
    finally:
        if os.path.exists(temp):
            os.unlink(temp)


def _read_matching_grant(
    path: str, channel_id: UUID, group_id: str
) -> tuple[str, int] | None:
    if not path or not Path(path).is_absolute():
        return None
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, encoding="utf-8") as file:
            info = os.fstat(file.fileno())
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.getuid()
                or info.st_mode & 0o077
                or info.st_size > 8192
            ):
                return None
            grant = json.loads(decrypt(file.read(8193)))
        token = grant["token"]
        if (
            grant["channel_id"] == str(channel_id)
            and grant["group_id"] == group_id
            and isinstance(grant["expires_at"], int)
            and not isinstance(grant["expires_at"], bool)
            and 0 <= grant["expires_at"] <= 253402300799  # UTC year 9999
            and isinstance(token, str)
            and TOKEN_PATTERN.fullmatch(token)
        ):
            return token, grant["expires_at"]
    except (OSError, InvalidToken, KeyError, ValueError, TypeError):
        pass
    return None


def load_grant(
    path: str,
    channel_id: UUID,
    group_id: str,
    *,
    min_valid_seconds: int = 60,
) -> str | None:
    grant = _read_matching_grant(path, channel_id, group_id)
    if grant is not None and grant[1] > time.time() + min_valid_seconds:
        return grant[0]
    return None


def inspect_grant(path: str, channel_id: UUID, group_id: str) -> dict:
    """Only local evidence; never verifies current VK rights or DB ownership."""
    grant = _read_matching_grant(path, channel_id, group_id)
    threshold = 15 * 60
    result = {
        "status": "grant_unavailable_or_mismatched",
        "expires_at_unix": None,
        "remaining_seconds": None,
        "min_valid_seconds": threshold,
        "db_verified": False,
        "vk_verified": False,
    }
    if grant is None:
        return result
    expiry = grant[1]
    delta = expiry - time.time()
    remaining = max(0, int(delta))
    result.update(
        status=(
            "ready_local"
            if delta > threshold
            else "expired" if delta <= 0 else "insufficient_validity"
        ),
        expires_at_unix=expiry,
        remaining_seconds=remaining,
    )
    return result
