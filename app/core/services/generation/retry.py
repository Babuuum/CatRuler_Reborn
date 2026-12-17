"""Bounded generation transport retries without resubmitting unknown results."""

import asyncio
from collections.abc import Callable

import httpx

TIMEOUT_LADDER = (5, 10, 30, 120, 600)
LONG_DIAGNOSTIC_SECONDS = sum(TIMEOUT_LADDER)
# HTTPX's pool acquisition and connection establishment occur before any
# inference request is written. Generic ConnectError may hide TLS failures.
PRE_DISPATCH = (httpx.PoolTimeout, httpx.ConnectTimeout)


class PendingResultError(RuntimeError):
    """Accepted event has not yielded a terminal result."""


class GenerationTransportLimitError(RuntimeError):
    """Public-safe timeout/retry cause, without addresses or request content."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def timeout_fields(seconds: float) -> dict[str, float]:
    # Let HTTPX report a typed before-send timeout before the outer deadline
    # cancels the entire operation and makes its receipt ambiguous.
    setup = min(5.0, seconds * 0.9)
    return httpx.Timeout(seconds, connect=setup, pool=setup).as_dict()


class RetryBudget:
    def __init__(self, seconds: float, *, clock: Callable[[], float] | None = None):
        self._clock = clock or asyncio.get_running_loop().time
        self._deadline = self._clock() + min(seconds, LONG_DIAGNOSTIC_SECONDS)

    @property
    def remaining(self) -> float:
        return max(0.0, self._deadline - self._clock())

    async def run(self, action, *, accepted_read=False, before_retry=None):
        for index, rung in enumerate(TIMEOUT_LADDER):
            allowance = min(rung, self.remaining)
            if allowance <= 0:
                break
            if index and before_retry is not None:
                try:
                    async with asyncio.timeout(self.remaining):
                        await before_retry()
                except TimeoutError:
                    raise GenerationTransportLimitError(
                        "retry_authorization_deadline"
                    ) from None
                allowance = min(rung, self.remaining)
                if allowance <= 0:
                    break
            try:
                async with asyncio.timeout(allowance):
                    return await action(allowance)
            except PRE_DISPATCH as exc:
                reason = (
                    "pool_timeout_before_dispatch"
                    if isinstance(exc, httpx.PoolTimeout)
                    else "connect_timeout_before_dispatch"
                )
            except (PendingResultError, httpx.TransportError, TimeoutError) as exc:
                if not accepted_read:
                    raise GenerationTransportLimitError(
                        "inference_receipt_unknown"
                    ) from None
                if isinstance(exc, httpx.ConnectError):
                    # Do not loop on TLS certificates or other generic setup errors.
                    raise GenerationTransportLimitError(
                        "result_transport_unverified"
                    ) from None
                reason = "accepted_result_not_received"
        else:
            raise GenerationTransportLimitError(reason)
        raise GenerationTransportLimitError("generation_deadline_reached")
