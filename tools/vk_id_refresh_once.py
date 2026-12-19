"""Refresh a separately enrolled VK ID photos grant; never publish."""

import json
import sys
from pathlib import Path
from uuid import UUID

from app.core.services.posters.vk_auth import positive_id
from app.core.services.posters.vk_id_refresh import (
    RefreshStatus,
    _valid_redirect,
    refresh_if_due,
)
from app.core.settings import get_settings


def main(argv: list[str] | None = None) -> int:
    try:
        if sys.argv[1:] if argv is None else argv:
            raise ValueError
        settings = get_settings()
        if settings.VK_ID_STANDALONE_REFRESH_ENABLED is not True:
            print(json.dumps({"status": RefreshStatus.DISABLED}))
            return 0
        location = Path(settings.VK_ID_REFRESH_FILE)
        legacy = Path(settings.VK_PHOTO_AUTH_FILE)
        # Both paths explicit; resolve only locally to reject aliases. A
        # symlink at the renewable path itself is never accepted by the store.
        if (
            not location.is_absolute()
            or not legacy.is_absolute()
            or location.resolve() == legacy.resolve()
            or not _valid_redirect(settings.VK_ID_REFRESH_REDIRECT_URI)
        ):
            raise ValueError
        try:
            if location.samefile(legacy):
                raise ValueError
        except FileNotFoundError:
            pass
        channel_id = UUID(settings.CATRULER_DAILY_CHANNEL_ID)
        group_id = positive_id(settings.CATRULER_DAILY_GROUP_ID)
        client_id = positive_id(settings.VK_ID_REFRESH_CLIENT_ID)
        user_id = positive_id(settings.VK_ID_REFRESH_USER_ID)
        result = refresh_if_due(
            str(location),
            channel_id,
            group_id,
            client_id=client_id,
            user_id=user_id,
            redirect_uri=settings.VK_ID_REFRESH_REDIRECT_URI,
        )
    except Exception:
        # Never log exception strings: settings or HTTP errors can echo input.
        result = RefreshStatus.INVALID
    print(json.dumps({"status": result}))
    return (
        1
        if result in {RefreshStatus.INVALID, RefreshStatus.REAUTHORIZATION_REQUIRED}
        else 0
    )


if __name__ == "__main__":
    raise SystemExit(main())
