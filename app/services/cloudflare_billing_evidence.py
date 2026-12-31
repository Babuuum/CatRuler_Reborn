"""Fresh read-only evidence for the expressly enabled Cloudflare Free mode."""

import asyncio
import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import httpx

from app.publication_queue.provider_wire_trace import (
    AuthorityOutcome,
    ParserOutcome,
    Reason,
    Terminal,
    transport_reason,
)

MODE = "free_inferred_no_subscription"
TTL = timedelta(minutes=5)
MAX_BODY = 16384
_ROOT = "https://api.cloudflare.com/client/v4/accounts"


@dataclass(frozen=True)
class BillingFreeProof:
    account: str
    plan_hash: str
    observed: datetime
    expires: datetime

    def current(self, account, plan_hash, now):
        return (self.account, self.plan_hash) == (
            account,
            plan_hash,
        ) and self.observed <= now < self.expires <= self.observed + TTL


def _unique(values):
    result = dict(values)
    if len(result) != len(values):
        raise ValueError("ambiguous response")
    return result


def _invalid_constant(_):
    raise ValueError("invalid JSON value")


def canonical_empty(raw):
    doc = json.loads(
        raw.decode("utf-8"), object_pairs_hook=_unique, parse_constant=_invalid_constant
    )
    if (
        type(doc) not in (dict,)
        or not {"success", "errors", "result", "result_info"} <= doc.keys()
        or set(doc) - {"success", "errors", "messages", "result", "result_info"}
        or doc["success"] is not True
        or doc["errors"] != []
        or doc.get("messages", []) != []
        or doc["result"] != []
    ):
        return False
    info = doc["result_info"]
    if (
        type(info) not in (dict,)
        or not {"page", "per_page"} <= info.keys()
        or set(info)
        - {"page", "per_page", "count", "total_count", "total_pages", "next_page"}
        or any(type(v) not in (int,) for k, v in info.items() if k != "next_page")
        or info.get("next_page", False) is not False
    ):
        return False
    return (
        info["page"] == 1
        and info["per_page"] == 25
        and all(info.get(k, 0) == 0 for k in ("count", "total_count", "total_pages"))
    )


class _BillingTraceTransport(httpx.AsyncBaseTransport):
    def __init__(self, inner, trace):
        self._inner, self._trace = inner, trace

    async def handle_async_request(self, request):
        self._trace.enter()
        try:
            response = await self._inner.handle_async_request(request)
        except BaseException as exc:
            self._trace.failure(transport_reason(exc))
            raise
        self._trace.headers(response)
        self._trace.wrap_response(response)
        return response

    async def aclose(self):
        try:
            await self._inner.aclose()
        except BaseException as exc:
            self._trace.failure(
                Reason.CANCELLED
                if isinstance(exc, asyncio.CancelledError)
                else Reason.TRANSPORT_CLOSE
            )
            raise
        else:
            self._trace.transport_closed()


class SubscriptionEvidence:
    """Single observation per admitted operation, including unsuccessful attempts."""

    def __init__(
        self, account, plan_hash, admit, read_secret, *, clock=None, trace_factory=None
    ):
        if not (
            re.fullmatch(r"[a-f0-9]{32}", account)
            and re.fullmatch(r"[a-f0-9]{64}", plan_hash)
        ):
            raise ValueError("unscoped billing evidence")
        self.account, self.plan_hash = account, plan_hash
        self._admit, self._read_secret = admit, read_secret
        self._clock = clock or (lambda: datetime.now(UTC))
        self._lock = asyncio.Lock()
        self._attempted = False
        self._proof = None
        self._trace_factory = trace_factory

    async def get(self):
        async with self._lock:
            if not self._attempted:
                self._attempted = True
                trace = None
                if self._trace_factory is not None:
                    try:
                        trace = self._trace_factory()
                    except Exception:
                        pass
                parser, authority, terminal = (
                    ParserOutcome.NOT_RUN,
                    AuthorityOutcome.UNKNOWN,
                    Terminal.UNKNOWN,
                )
                try:
                    deadline = await self._admit()
                    if self._clock() >= deadline:
                        if trace is not None:
                            trace.failure(Reason.PRE_WIRE_DENIED)
                        authority, terminal = AuthorityOutcome.DENIED, Terminal.DENIED
                        return None
                    secret = self._read_secret()
                    remaining = (deadline - self._clock()).total_seconds()
                    if remaining <= 0:
                        if trace is not None:
                            trace.failure(Reason.PRE_WIRE_DENIED)
                        authority, terminal = AuthorityOutcome.DENIED, Terminal.DENIED
                        return None
                    async with asyncio.timeout(min(5, remaining)):
                        raw = await self._fetch(secret, deadline=deadline, trace=trace)
                    try:
                        cleared = raw is not None and canonical_empty(raw)
                    except (ValueError, UnicodeError, RecursionError):
                        parser, authority, terminal = (
                            ParserOutcome.DENIED,
                            AuthorityOutcome.DENIED,
                            Terminal.DENIED,
                        )
                        if trace is not None:
                            trace.failure(Reason.PARSE)
                        return None
                    if cleared:
                        parser = ParserOutcome.ACCEPTED
                        now = self._clock()
                        expires = min(now + TTL, deadline)
                        if now < expires:
                            self._proof = BillingFreeProof(
                                self.account, self.plan_hash, now, expires
                            )
                            authority, terminal = (
                                AuthorityOutcome.ACCEPTED,
                                Terminal.ACCEPTED,
                            )
                        else:
                            authority, terminal = (
                                AuthorityOutcome.DENIED,
                                Terminal.DENIED,
                            )
                    else:
                        parser = (
                            ParserOutcome.DENIED
                            if raw is not None
                            else ParserOutcome.UNKNOWN
                        )
                        authority, terminal = AuthorityOutcome.DENIED, Terminal.DENIED
                        if trace is not None and raw is not None:
                            trace.failure(Reason.PARSE)
                except asyncio.CancelledError:
                    if trace is not None:
                        trace.failure(Reason.CANCELLED)
                    raise
                except Exception:
                    # No status body, URL diagnostics, or credential may leave this boundary.
                    return None
                finally:
                    if trace is not None:
                        trace.finish(
                            parser=parser, authority=authority, terminal=terminal
                        )
                        trace.emit_once()
            return self._current()

    def _current(self):
        proof = self._proof
        if proof and proof.current(self.account, self.plan_hash, self._clock()):
            return proof
        return None

    async def cached(self):
        """Read a completed observation without admitting or attempting HTTP."""
        async with self._lock:
            return self._current()

    async def _fetch(self, secret, *, deadline, trace=None):
        transport = httpx.AsyncHTTPTransport(verify=True, trust_env=False, retries=0)
        if trace is not None:
            transport = _BillingTraceTransport(transport, trace)
        async with httpx.AsyncClient(
            follow_redirects=False,
            trust_env=False,
            timeout=httpx.Timeout(4),
            transport=transport,
        ) as client:
            if self._clock() >= deadline:
                if trace is not None:
                    trace.failure(Reason.PRE_WIRE_DENIED)
                return None
            async with client.stream(
                "GET",
                f"{_ROOT}/{self.account}/subscriptions",
                headers={
                    "Authorization": f"Bearer {secret}",
                    "Accept": "application/json",
                    "Accept-Encoding": "identity",
                },
            ) as response:
                h = response.headers
                if (
                    response.status_code != 200
                    or any(
                        key in h
                        for key in (
                            "link",
                            "location",
                            "x-next-page",
                            "x-next-cursor",
                            "cf-pagination-cursor",
                            "x-pagination-cursor",
                            "x-total-count",
                            "x-total-pages",
                        )
                    )
                    or h.get("content-encoding", "identity") != "identity"
                    or h.get("content-type", "").split(";", 1)[0].strip().lower()
                    != "application/json"
                ):
                    return None
                declared = h.get("content-length")
                if declared is not None and (
                    not re.fullmatch(r"[0-9]{1,5}", declared)
                    or int(declared) > MAX_BODY
                ):
                    return None
                out = bytearray()
                async for chunk in response.aiter_bytes(chunk_size=4096):
                    if len(chunk) + len(out) > MAX_BODY:
                        return None
                    out.extend(chunk)
                if declared is not None and len(out) != int(declared):
                    return None
                return bytes(out)
