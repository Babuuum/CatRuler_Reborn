"""Bind a temporary, photos-only VK user credential without exposing it in chat."""

import argparse
import getpass
import secrets
import sys
import time
import warnings
from pathlib import Path
from uuid import UUID

import httpx

from app.core.services.posters.vk_auth import (
    VKAuthError,
    authorization_url,
    parse_callback,
    positive_id,
    verify_photo_rights,
    write_grant,
)
from app.core.settings import get_settings


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--app-id", required=True, type=positive_id)
    parser.add_argument("--channel-id", required=True, type=UUID)
    parser.add_argument("--group-id", required=True, type=positive_id)
    parser.add_argument("--user-id", required=True, type=positive_id)
    args = parser.parse_args()
    if not sys.stdin.isatty():
        parser.error(
            "Use an interactive terminal; do not pass OAuth responses as arguments"
        )
    try:
        path = Path(get_settings().VK_PHOTO_AUTH_FILE)
        if not path.is_absolute():
            raise VKAuthError("Set VK_PHOTO_AUTH_FILE to an absolute private file path")
        state = secrets.token_urlsafe(24)
        started = int(time.time())
        print(authorization_url(args.app_id, state), flush=True)
        with warnings.catch_warnings():
            warnings.simplefilter("error", getpass.GetPassWarning)
            redirect = getpass.getpass("Paste the final VK redirect URL (hidden): ")
        token, user, ttl = parse_callback(redirect, state)
        expires_at = started + ttl
        if user != args.user_id or expires_at <= time.time() + 60:
            raise VKAuthError("VK account mismatch or authorization expired")
        with httpx.Client(
            timeout=httpx.Timeout(15, connect=5),
            follow_redirects=False,
            trust_env=False,
        ) as client:
            verify_photo_rights(client, token, user, args.group_id)
        write_grant(path, args.channel_id, args.group_id, token, expires_at)
    except VKAuthError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    except (OSError, ValueError, getpass.GetPassWarning):
        print("VK authorization could not be saved or read safely", file=sys.stderr)
        return 1
    print("VK photo access verified and stored encrypted for this channel.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
