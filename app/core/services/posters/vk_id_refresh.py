"""Isolated VK ID refresh support (not used by legacy OAuth grants)."""

import fcntl
import json
import os
import re
import secrets
import stat
import tempfile
import time
from contextlib import contextmanager
from enum import StrEnum
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID

import httpx
from cryptography.fernet import InvalidToken

from app.core.services.posters.vk_auth import (
    TOKEN_PATTERN,
    positive_id,
    verify_photo_rights,
)
from app.core.utils.crypto import decrypt, encrypt

ENDPOINT = "https://id.vk.ru/oauth2/auth"


def _private(meta, kind):
    return (
        kind(meta.st_mode) and meta.st_uid == os.getuid() and not meta.st_mode & 0o077
    )


def _write(path, document):
    fd, filename = tempfile.mkstemp(prefix=".vk-id-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as file:
            file.write(encrypt(json.dumps(document)))
            file.flush()
            os.fsync(file.fileno())
        os.replace(filename, path)
        fd = os.open(path.parent, os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        if os.path.exists(filename):
            os.unlink(filename)


def _token(value):
    return isinstance(value, str) and TOKEN_PATTERN.fullmatch(value) is not None


def _valid_redirect(value):
    if (
        not isinstance(value, str)
        or any(c.isspace() or ord(c) < 32 for c in value)
        or "#" in value
    ):
        return False
    parsed = urlsplit(value)
    return (
        parsed.scheme == "https"
        and bool(parsed.hostname)
        and parsed.username is None
        and parsed.password is None
        and (parsed.port is None or 0 < parsed.port <= 65535)
    )


def _rotate(path, grant, client, margin, *, verify_rights=True):
    state = secrets.token_urlsafe(24)
    started = int(time.time())
    # Consume before send. A crash or unclear response must never replay it.
    _write(path, {"kind": "vk_id_rotation_requires_reauthorization"})
    response = client.post(
        ENDPOINT,
        params={
            "grant_type": "refresh_token",
            "client_id": grant["client_id"],
            "redirect_uri": grant["redirect_uri"],
            "device_id": grant["device_id"],
            "state": state,
        },
        data={"refresh_token": grant["refresh_token"]},
    )
    response.raise_for_status()
    reply = response.json()
    access, refresh, ttl = (
        reply["access_token"],
        reply["refresh_token"],
        reply["expires_in"],
    )
    if (
        "error" in reply
        or reply.get("state") != state
        or not isinstance(reply.get("scope"), str)
        or "photos" not in re.split(r"[,\s]+", reply["scope"])
        or str(reply.get("user_id")) != grant["user_id"]
        or not _token(access)
        or not _token(refresh)
        or refresh == grant["refresh_token"]
        or access == refresh
        or not isinstance(ttl, int)
        or isinstance(ttl, bool)
        or not margin < ttl <= 86400
        or str(reply.get("token_type", "")).lower() != "bearer"
    ):
        return None
    if verify_rights:
        verify_photo_rights(
            client, access, grant["user_id"], grant["group_id"], api_domain="api.vk.ru"
        )
    expiry = started + ttl
    if expiry <= time.time() + margin:
        return None
    _write(
        path,
        {
            **grant,
            "access_token": access,
            "refresh_token": refresh,
            "expires_at": expiry,
        },
    )
    return access


@contextmanager
def _locked(path):
    if not path.is_absolute() or not _private(path.parent.lstat(), stat.S_ISDIR):
        raise ValueError
    lock = path.with_suffix(path.suffix + ".lock")
    fd = os.open(lock, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        if not _private(os.fstat(fd), stat.S_ISREG):
            raise ValueError
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


def import_photo_grant(
    path, channel_id, group_id, *, user_id, client_id, redirect_uri, envelope
):
    """Import a trusted official exchange response from the local operator."""
    if not _valid_redirect(redirect_uri):
        raise ValueError
    group_id, user_id, client_id = map(positive_id, (group_id, user_id, client_id))
    # Operator supplies exchange metadata; never infer issue time from import.
    data = envelope["result"]
    issued, ttl = envelope["issued_at"], data["expires_in"]
    access, refresh, device = (
        data["access_token"],
        data["refresh_token"],
        envelope["device_id"],
    )
    seconds = (issued, ttl)
    if (
        envelope["client_id"] != client_id
        or envelope["redirect_uri"] != redirect_uri
        or str(data["user_id"]) != user_id
        or "error" in data
        or not isinstance(data.get("scope"), str)
        or "photos" not in re.split(r"[,\s]+", data["scope"])
        or str(data.get("token_type", "")).lower() != "bearer"
        or not _token(access)
        or not _token(refresh)
        or access == refresh
        or not isinstance(device, str)
        or not 1 <= len(device) <= 256
        or not all(isinstance(v, int) and not isinstance(v, bool) for v in seconds)
        or issued > time.time()
        or not 900 < ttl <= 86400
        or issued + ttl <= time.time() + 900
    ):
        raise ValueError
    with _locked(path):
        # Even a failed-rotation marker requires explicit operator removal.
        if os.path.lexists(path):
            raise FileExistsError
        with httpx.Client(
            timeout=httpx.Timeout(15, connect=5),
            follow_redirects=False,
            trust_env=False,
        ) as client:
            verify_photo_rights(
                client, access, user_id, group_id, api_domain="api.vk.ru"
            )
        if issued + ttl <= time.time() + 900:
            raise ValueError
        _write(
            path,
            {
                "kind": "vk_id_renewable_photos",
                "channel_id": str(channel_id),
                "group_id": group_id,
                "user_id": user_id,
                "client_id": client_id,
                "redirect_uri": redirect_uri,
                "device_id": device,
                "access_token": access,
                "refresh_token": refresh,
                "expires_at": issued + ttl,
            },
        )


def _load_bound_grant(path, channel_id, group_id, client_id, redirect_uri, user_id):
    source = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(source, encoding="utf-8") as file:
        meta = os.fstat(file.fileno())
        if not _private(meta, stat.S_ISREG) or meta.st_size > 16384:
            raise ValueError
        grant = json.loads(decrypt(file.read(16385)))
    if grant == {"kind": "vk_id_rotation_requires_reauthorization"}:
        return None
    if (
        grant["kind"] != "vk_id_renewable_photos"
        or grant["client_id"] != positive_id(client_id)
        or grant["user_id"] != positive_id(user_id)
        or grant["redirect_uri"] != redirect_uri
        or grant["channel_id"] != str(channel_id)
        or grant["group_id"] != positive_id(group_id)
        or not _token(grant["access_token"])
        or not _token(grant["refresh_token"])
        or grant["access_token"] == grant["refresh_token"]
        or not isinstance(grant["expires_at"], int)
        or isinstance(grant["expires_at"], bool)
        or not isinstance(grant["device_id"], str)
        or not 1 <= len(grant["device_id"]) <= 256
        or not _valid_redirect(redirect_uri)
    ):
        raise ValueError
    positive_id(grant["user_id"])
    positive_id(grant["client_id"])
    return grant


class RefreshStatus(StrEnum):
    DISABLED = "disabled"
    NOT_ENROLLED = "not_enrolled"
    NOT_DUE = "not_due"
    ROTATED = "rotated"
    REAUTHORIZATION_REQUIRED = "reauthorization_required"
    LOCKED = "already_running"
    INVALID = "invalid_configuration_or_grant"


_REFRESH_ERRORS = (
    OSError,
    ValueError,
    KeyError,
    TypeError,
    AttributeError,
    InvalidToken,
    httpx.HTTPError,
)


def refresh_if_due(
    location: str,
    channel_id: UUID,
    group_id: str,
    *,
    client_id: str,
    redirect_uri: str,
    user_id: str,
    margin: int = 900,
) -> RefreshStatus:
    """One bounded refresh exchange, never a post or a photo API request."""
    path = Path(location)
    if (
        not path.is_absolute()
        or not isinstance(margin, int)
        or isinstance(margin, bool)
        or not 1 <= margin <= 900
    ):
        return RefreshStatus.INVALID
    try:
        # A missing grant is the normal pre-authorization state. Do not even
        # create a lock file (or resolve any provider hostname) for that state.
        path.lstat()
    except FileNotFoundError:
        return RefreshStatus.NOT_ENROLLED
    except OSError:
        return RefreshStatus.INVALID
    try:
        with _locked(path):
            grant = _load_bound_grant(
                path, channel_id, group_id, client_id, redirect_uri, user_id
            )
            if grant is None:
                return RefreshStatus.REAUTHORIZATION_REQUIRED
            if grant["expires_at"] > time.time() + margin:
                return RefreshStatus.NOT_DUE
            try:
                with httpx.Client(
                    timeout=httpx.Timeout(15, connect=5),
                    follow_redirects=False,
                    trust_env=False,
                ) as client:
                    access = _rotate(path, grant, client, margin, verify_rights=False)
            except _REFRESH_ERRORS:
                # The durable consume-before-send marker remains authoritative
                # on uncertain outcomes. Never catch and replay the exchange.
                return RefreshStatus.REAUTHORIZATION_REQUIRED
            return (
                RefreshStatus.ROTATED
                if access
                else RefreshStatus.REAUTHORIZATION_REQUIRED
            )
    except BlockingIOError:
        return RefreshStatus.LOCKED
    except _REFRESH_ERRORS:
        return RefreshStatus.INVALID


def renewable_photo_token(
    location: str,
    channel_id: UUID,
    group_id: str,
    *,
    client_id: str,
    redirect_uri: str,
    user_id: str,
    margin: int = 900,
) -> str | None:
    path = Path(location)
    if not path.is_absolute():
        return None
    try:
        with _locked(path):
            grant = _load_bound_grant(
                path, channel_id, group_id, client_id, redirect_uri, user_id
            )
            if grant is None:
                return None
            with httpx.Client(
                timeout=httpx.Timeout(15, connect=5),
                follow_redirects=False,
                trust_env=False,
            ) as client:
                if grant["expires_at"] > time.time() + margin:
                    access = grant["access_token"]
                    verify_photo_rights(
                        client,
                        access,
                        grant["user_id"],
                        group_id,
                        api_domain="api.vk.ru",
                    )
                    return (
                        access if grant["expires_at"] > time.time() + margin else None
                    )
                return _rotate(path, grant, client, margin)
    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        AttributeError,
        InvalidToken,
        httpx.HTTPError,
    ):
        return None
