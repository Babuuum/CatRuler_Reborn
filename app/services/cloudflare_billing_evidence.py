"""Fresh read-only evidence for the expressly enabled Cloudflare Free mode."""

import asyncio
import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import httpx

from app.core.services.generation.cloudflare_observation import (
    GET,
    billing_observer,
    capture,
    current_capture,
    selected_transport,
)
from app.core.services.generation.observation import (
    PhysicalSource,
    Reason,
    Signal,
    Stage,
    emit,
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


class SubscriptionEvidence:
    """Single observation per admitted operation, including unsuccessful attempts."""

    def __init__(
        self,
        account,
        plan_hash,
        admit,
        read_secret,
        *,
        clock=None,
        _observer=None,
        _fixture_transport=None,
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
        self._observer, self._fixture_transport = (
            billing_observer(_observer),
            _fixture_transport,
        )

    async def get(self):
        with capture(self._observer, stage=Stage.BILLING_SUBSCRIPTION) as trace:
            return await self._observe_once(trace)

    async def _observe_once(self, trace):
        async with self._lock:
            obs = self._observer
            cached = self._attempted
            if not self._attempted:
                self._attempted = True
                try:
                    try:
                        deadline = await self._admit()
                    except Exception:
                        emit(
                            obs,
                            Stage.BILLING_SUBSCRIPTION,
                            Signal.DENIED,
                            reason=Reason.NO_WIRE,
                        )
                        raise
                    if self._clock() >= deadline:
                        emit(
                            obs,
                            Stage.BILLING_SUBSCRIPTION,
                            Signal.DENIED,
                            reason=Reason.DEADLINE,
                        )
                        return None
                    if (
                        self._fixture_transport is not None
                        and type(self._fixture_transport) is not httpx.MockTransport
                    ):
                        emit(
                            obs,
                            Stage.BILLING_SUBSCRIPTION,
                            Signal.DENIED,
                            reason=Reason.NO_WIRE,
                        )
                        return None
                    try:
                        secret = self._read_secret()
                    except Exception:
                        emit(
                            obs,
                            Stage.BILLING_SUBSCRIPTION,
                            Signal.DENIED,
                            reason=Reason.NO_WIRE,
                        )
                        raise
                    try:
                        async with asyncio.timeout(5):
                            raw = await self._fetch(secret)
                        empty = raw is not None and canonical_empty(raw)
                    except BaseException:
                        if trace is not None:
                            trace.event(
                                Stage.BILLING_SUBSCRIPTION,
                                Signal.UNKNOWN,
                                Reason.UNRESOLVED,
                            )
                        raise
                    if trace is not None and trace.entered:
                        if empty:
                            trace.event(Stage.BILLING_SUBSCRIPTION, Signal.PARSED)
                        else:
                            trace.event(
                                Stage.BILLING_SUBSCRIPTION,
                                Signal.UNKNOWN,
                                Reason.INVALID,
                            )
                    if empty:
                        now = self._clock()
                        expires = min(now + TTL, deadline)
                        if now < expires:
                            self._proof = BillingFreeProof(
                                self.account, self.plan_hash, now, expires
                            )
                            emit(obs, Stage.BILLING_SUBSCRIPTION, Signal.PROOF_CHECKED)
                except Exception:
                    # No status body, URL diagnostics, or credential may leave this boundary.
                    return None
            proof = self._proof
            if proof and proof.current(self.account, self.plan_hash, self._clock()):
                if cached:
                    emit(obs, Stage.BILLING_CACHE, Signal.PROOF_CHECKED)
                return proof
            if cached:
                emit(
                    obs,
                    Stage.BILLING_CACHE,
                    Signal.DENIED,
                    reason=Reason.EXPIRED if proof else Reason.NOT_CLAIMED,
                )
            return None

    async def _fetch(self, secret):
        trace = current_capture()
        if type(self._fixture_transport) is httpx.MockTransport:
            transport = self._fixture_transport
            source = PhysicalSource.FIXTURE
        else:
            transport = httpx.AsyncHTTPTransport(
                verify=True, trust_env=False, retries=0
            )
            source = PhysicalSource.VERIFIED_DIRECT_TLS
        transport = selected_transport(
            transport,
            trace,
            Stage.BILLING_SUBSCRIPTION,
            GET,
            source,
            trace is not None
            and trace.observer.channel.storage_fingerprint[1] is not None,
        )
        async with httpx.AsyncClient(
            follow_redirects=False,
            trust_env=False,
            timeout=httpx.Timeout(4),
            transport=transport,
        ) as client:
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
                if trace is not None and trace.entered and response.status_code != 200:
                    trace.event(
                        Stage.BILLING_SUBSCRIPTION, Signal.UNKNOWN, Reason.AUTHORITY
                    )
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
                result = bytes(out)
                if trace is not None and trace.entered:
                    trace.event(Stage.BILLING_SUBSCRIPTION, Signal.BODY_COMPLETE)
                return result
