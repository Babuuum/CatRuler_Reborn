"""Store a newly issued VK ID renewable grant via hidden interactive input."""

import getpass
import json
import sys
import warnings
from pathlib import Path
from uuid import UUID

import httpx

from app.core.logging import setup_logging
from app.core.services.posters.vk_id_refresh import import_photo_grant
from app.core.settings import get_settings


def main():
    if not sys.stdin.isatty():
        print(
            "Use an interactive terminal; never provide tokens as arguments.",
            file=sys.stderr,
        )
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
        with warnings.catch_warnings():
            warnings.simplefilter("error", getpass.GetPassWarning)
            raw = getpass.getpass("Official exchange envelope JSON (hidden): ")
        if len(raw) > 16384:
            raise ValueError
        import_photo_grant(
            path,
            UUID(settings.CATRULER_DAILY_CHANNEL_ID),
            settings.CATRULER_DAILY_GROUP_ID,
            user_id=settings.VK_ID_REFRESH_USER_ID,
            client_id=settings.VK_ID_REFRESH_CLIENT_ID,
            redirect_uri=settings.VK_ID_REFRESH_REDIRECT_URI,
            envelope=json.loads(raw),
        )
    except FileExistsError:
        print(
            "Grant already exists. Review it before deliberately replacing it.",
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
        print("Grant import failed; nothing was published.", file=sys.stderr)
        return 1
    print("Renewable grant verified and stored; nothing was published.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
