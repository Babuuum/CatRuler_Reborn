"""Best-effort local analytics: never authorize, retry, or expose generation data."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from uuid import uuid4

import httpx
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.core.logger import get_logger
from app.core.services.generation.retry import PRE_DISPATCH
from app.repositories import model_usage_repo as repo
from app.repositories.model_usage_repo import Blocker, ModelRoute

logger = get_logger(__name__)
# Bound the extra work and keep analytics separate from caller transactions.
WRITE_TIMEOUT = 0.75


def blocker_from_http(status: int) -> Blocker | None:
    if status < 400:
        return None
    return {
        401: Blocker.PROVIDER_AUTH,
        403: Blocker.PROVIDER_AUTH,
        402: Blocker.PROVIDER_BILLING,
        429: Blocker.PROVIDER_LIMIT,
    }.get(status, Blocker.PROVIDER_FAILURE)


class ModelUsage:
    def __init__(self, sessions):
        self._sessions = sessions

    @classmethod
    def from_session(cls, db):
        bind = db.bind if isinstance(db, AsyncSession) else None
        return cls(async_sessionmaker(bind)) if isinstance(bind, AsyncEngine) else None

    async def _write(self, operation, *args):
        try:
            async with asyncio.timeout(WRITE_TIMEOUT):
                async with self._sessions() as db:
                    await operation(db, *args)
        except Exception:
            logger.warning("model_usage_write_unavailable")

    async def blocked(self, route: ModelRoute, reason: Blocker):
        await self._write(repo.block, route, reason)

    async def flush(self, writes, route: ModelRoute, terminal_blocker: Blocker | None):
        for operation, args in writes:
            await self._write(operation, *args)
        if terminal_blocker is not None:
            await self.blocked(route, terminal_blocker)

    async def observe(
        self,
        route: ModelRoute,
        request: Callable[[], Awaitable],
        *,
        on_blocked=None,
        defer=None,
    ):
        async def record(*args):
            if defer is not None:
                defer(repo.finish, *args)
            else:
                await self._write(repo.finish, *args)

        attempt_id = uuid4()
        attempted_at = datetime.now(UTC)
        try:
            # There is no awaited or fallible telemetry before client handoff.
            response = await request()
        except PRE_DISPATCH:
            # Connection or pool setup failed before any request could be sent.
            raise
        except (httpx.RequestError, asyncio.CancelledError, TimeoutError):
            if on_blocked is not None:
                on_blocked()
            # Preserve the original cancellation/error. This bounded best-effort
            # write runs after handoff; unfinished processes can lose evidence.
            await record(
                route,
                attempt_id,
                attempted_at,
                False,
                Blocker.TRANSPORT_UNKNOWN,
            )
            raise
        except Exception:
            if on_blocked is not None:
                on_blocked()
            await record(
                route,
                attempt_id,
                attempted_at,
                False,
                Blocker.PROVIDER_RESULT_FAILURE,
            )
            raise
        reason = blocker_from_http(response.status_code)
        if reason is not None and on_blocked is not None:
            on_blocked()
        await record(route, attempt_id, attempted_at, True, reason)
        return response


async def record_availability_failure(generator, models, exc):
    if not isinstance(getattr(generator, "usage", None), ModelUsage):
        return
    if not isinstance(exc.detail, dict):
        return
    code = exc.detail.get("code")
    if code == "model_disabled":
        kind = exc.detail.get("kind")
        if kind in models:
            await generator.record_blocker(
                Blocker.MODEL_DISABLED, key=models[kind], image=kind == "image"
            )
    elif code == "model_availability_unavailable":
        for kind, key in models.items():
            await generator.record_blocker(
                Blocker.AVAILABILITY_UNKNOWN, key=key, image=kind == "image"
            )
