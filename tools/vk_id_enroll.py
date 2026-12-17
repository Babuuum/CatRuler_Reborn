"""Owner-operated VK ID PKCE enrollment; never publishes or uploads media."""

import base64
import getpass
import hashlib
import hmac
import os
import secrets
import sys
import time
import warnings
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlsplit
from uuid import UUID

import httpx

from app.core.logging import setup_logging
from app.core.services.posters.vk_auth import positive_id
from app.core.services.posters.vk_id_refresh import (
    ENDPOINT,
    _valid_redirect,
    import_photo_grant,
)
from app.core.settings import get_settings

AUTHORIZE_URL = "https://id.vk.ru/authorize"


def authorization_url(client_id, redirect, verifier, state):
    if not _valid_redirect(redirect) or "?" in redirect:
        raise ValueError
    challenge = (
        base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest())
        .decode("ascii")
        .rstrip("=")
    )
    return (
        AUTHORIZE_URL
        + "?"
        + urlencode(
            {
                "client_id": positive_id(client_id),
                "redirect_uri": redirect,
                "response_type": "code",
                "scope": "photos",
                "state": state,
                "code_challenge": challenge,
                "code_challenge_method": "S256",
            }
        )
    )


def parse_callback(callback, redirect, state):
    if len(callback) > 8192 or not _valid_redirect(callback):
        raise ValueError
    actual, expected = urlsplit(callback), urlsplit(redirect)
    if (actual.scheme, actual.netloc, actual.path) != (
        expected.scheme,
        expected.netloc,
        expected.path,
    ):
        raise ValueError
    query = parse_qs(
        actual.query, keep_blank_values=True, strict_parsing=True, max_num_fields=16
    )
    if "error" in query or any(len(values) != 1 for values in query.values()):
        raise ValueError
    code, device, supplied = (query[name][0] for name in ("code", "device_id", "state"))
    if not 1 <= len(code) <= 4096 or not 1 <= len(device) <= 256:
        raise ValueError
    if not supplied.isascii() or not hmac.compare_digest(supplied, state):
        raise ValueError
    if any(ord(c) < 33 or ord(c) > 126 for c in code + device):
        raise ValueError
    return code, device


def exchange(client, *, client_id, redirect, verifier, state, code, device):
    response = client.post(
        ENDPOINT,
        params={
            "grant_type": "authorization_code",
            "client_id": client_id,
            "redirect_uri": redirect,
            "code_verifier": verifier,
            "state": state,
            "device_id": device,
        },
        data={"code": code},
    )
    response.raise_for_status()
    reply = response.json()
    if not isinstance(reply, dict) or "error" in reply or reply.get("state") != state:
        raise ValueError
    return reply


def main():
    if not sys.stdin.isatty():
        print("Run enrollment in an interactive terminal.", file=sys.stderr)
        return 1
    try:
        setup_logging()
        settings = get_settings()
        path = Path(settings.VK_ID_REFRESH_FILE)
        if (
            not path.is_absolute()
            or path.resolve() == Path(settings.VK_PHOTO_AUTH_FILE).resolve()
        ):
            raise ValueError
        if os.path.lexists(path):
            raise FileExistsError
        client_id = positive_id(settings.VK_ID_REFRESH_CLIENT_ID)
        user_id = positive_id(settings.VK_ID_REFRESH_USER_ID)
        channel = UUID(settings.CATRULER_DAILY_CHANNEL_ID)
        group = positive_id(settings.CATRULER_DAILY_GROUP_ID)
        redirect = settings.VK_ID_REFRESH_REDIRECT_URI
        verifier, state = secrets.token_urlsafe(64), secrets.token_urlsafe(32)
        print(authorization_url(client_id, redirect, verifier, state), flush=True)
        with warnings.catch_warnings():
            warnings.simplefilter("error", getpass.GetPassWarning)
            callback = getpass.getpass(
                "Paste the final registered callback URL (hidden): "
            )
        code, device = parse_callback(callback, redirect, state)
        issued_at = int(time.time())
        with httpx.Client(
            timeout=httpx.Timeout(15, connect=5),
            follow_redirects=False,
            trust_env=False,
        ) as client:
            reply = exchange(
                client,
                client_id=client_id,
                redirect=redirect,
                verifier=verifier,
                state=state,
                code=code,
                device=device,
            )
        import_photo_grant(
            path,
            channel,
            group,
            user_id=user_id,
            client_id=client_id,
            redirect_uri=redirect,
            envelope={
                "client_id": client_id,
                "redirect_uri": redirect,
                "device_id": device,
                "issued_at": issued_at,
                "result": reply,
            },
        )
    except FileExistsError:
        print(
            "Existing grant preserved. Stop the runner before deliberately replacing it.",
            file=sys.stderr,
        )
        return 1
    except (
        ValueError,
        KeyError,
        TypeError,
        OSError,
        getpass.GetPassWarning,
        httpx.HTTPError,
    ):
        print(
            "VK ID enrollment failed; no upload or publication was attempted.",
            file=sys.stderr,
        )
        return 1
    print("Renewable photo grant verified and stored. Nothing was published.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
