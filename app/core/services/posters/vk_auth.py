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

from app.core.services.generation.observation import Reason, Signal, Stage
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


_OBS_ERROR_MESSAGE_LIMIT = 256
_INT = int
_DICT = dict
_STR = str


def _explicit_probe_denial(data, error, code):
    """Only vetted exact VK denial envelopes; not a new domain validator."""
    return (
        type(data) is _DICT
        and data.keys() == {"error"}
        and type(error) is _DICT
        and error.keys() in ({"error_code"}, {"error_code", "error_msg"})
        and type(code) is _INT
        and code == 5
        and (
            "error_msg" not in error
            or (
                type(error["error_msg"]) is _STR
                and len(error["error_msg"]) <= _OBS_ERROR_MESSAGE_LIMIT
            )
        )
    )


def _unique_evidence_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError
        result[key] = value
    return result


def _reject_evidence_constant(_value):
    raise ValueError


_BYTES = bytes


def _corroborate_probe_denial(response, domain_error):
    """Corroborate only already-buffered bounded bytes; never read the stream."""
    try:
        if response.headers.get_list("content-encoding") not in ([], ["identity"]):
            return False
        body = response.content
        if type(body) is not _BYTES or not 1 <= len(body) <= 4096:
            return False
        if body.startswith(b"\xef\xbb\xbf"):
            return False
        parsed = json.loads(
            body.decode("utf-8", errors="strict"),
            object_pairs_hook=_unique_evidence_pairs,
            parse_constant=_reject_evidence_constant,
        )
        exact = parsed.get("error") if type(parsed) is _DICT else None
        code = exact.get("error_code") if type(exact) is _DICT else None
        return _explicit_probe_denial(parsed, exact, code) and exact == domain_error
    except (ValueError, RecursionError, httpx.ResponseNotRead):
        return False


def verify_photo_rights(
    client: httpx.Client,
    token: str,
    user_id: str,
    group_id: str,
    *,
    api_domain: str = "api.vk.com",
    _observed=None,
) -> None:
    if api_domain not in {"api.vk.com", "api.vk.ru"}:
        raise VKAuthError("Unsupported VK API domain")

    def call(method: str, **params: str):
        stage = Stage.VK_USER if method == "users.get" else Stage.VK_CAPABILITY
        if _observed is not None:
            _observed(stage, Signal.STARTED)
        response = client.post(
            f"https://{api_domain}/method/{method}",
            data={"v": VERSION, "access_token": token, **params},
        )
        if _observed is not None:
            _observed(stage, Signal.BODY_COMPLETE)
        if response.status_code != 200:
            if _observed is not None:
                _observed(stage, Signal.UNKNOWN, Reason.UNRESOLVED)
            raise VKAuthError(f"{method}: HTTP {response.status_code}")
        data = response.json()
        error = data.get("error")
        if isinstance(error, dict):
            code = error.get("error_code")
            if _observed is not None:
                if _explicit_probe_denial(
                    data, error, code
                ) and _corroborate_probe_denial(response, error):
                    _observed(stage, Signal.DEFINITIVE_REJECT)
                else:
                    _observed(stage, Signal.UNKNOWN, Reason.UNRESOLVED)
            raise VKAuthError(
                f"{method}: VK error {code if isinstance(code, int) and not isinstance(code, bool) else 'unknown'}"
            )
        return data["response"]

    try:
        people = call("users.get")
        if (
            not isinstance(people, list)
            or len(people) != 1
            or str(people[0]["id"]) != user_id
        ):
            if _observed is not None:
                _observed(Stage.VK_USER, Signal.DENIED, Reason.AUTHORITY)
            raise VKAuthError("VK user does not match the authorized account")
        if _observed is not None:
            _observed(Stage.VK_USER, Signal.PROOF_CHECKED)
        response = call("photos.getWallUploadServer", group_id=group_id)
        if not trusted_upload_url(response["upload_url"]):
            if _observed is not None:
                _observed(Stage.VK_CAPABILITY, Signal.DENIED, Reason.AUTHORITY)
            raise VKAuthError("VK did not provide a trusted photo upload address")
        if _observed is not None:
            _observed(Stage.VK_CAPABILITY, Signal.PROOF_CHECKED)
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
