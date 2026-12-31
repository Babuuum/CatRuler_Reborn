"""Explicit queue-only caption routes. Disabled roles can never see credentials."""

import asyncio
import json
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from hmac import compare_digest
from uuid import uuid4

import httpx

from app.core.services.generation.credential_routes import text as credential_text
from app.core.services.generation.provider_foundation.caption_contract import (
    CaptionContractError,
    choice_caption,
)

from .domain import digest
from .generation_adapter import (
    _ObservedGenerationTransport,
    item_bytes,
)
from .provider_wire_trace import (
    ParserOutcome,
    Phase,
    Reason,
    make_trace,
    transport_reason,
)

OPEN_MODEL = "z-ai/glm-5.3:free"
OPEN_ROOT = "https://openrouter.ai/api/v1"
KEY_URL = OPEN_ROOT + "/key"
MODEL_URL = OPEN_ROOT + "/model/" + OPEN_MODEL
CHAT_URL = OPEN_ROOT + "/chat/completions"
GIGA_SCOPES = frozenset({"GIGACHAT_API_B2B", "GIGACHAT_API_CORP"})
RANKS = (
    ("cf_glm_flash", "cloudflare", "@cf/zai-org/glm-4.7-flash"),
    ("gigachat_2", "gigachat", credential_text.GIGACHAT_MODEL),
    ("or_glm53_free", "open_router", OPEN_MODEL),
)
CAPTION_BUDGET = timedelta(seconds=58)
IMAGE_RESERVE = timedelta(seconds=60)
RANK_BUDGET_SECONDS = 18


class CaptionDeniedError(Exception):
    """Fixed fail-closed classification."""


class AdmissionReason(StrEnum):
    UNVERIFIED = "authority_unverified"
    ROLE_MISSING = "caption_role_missing"
    ROLE_EXPIRED = "caption_role_expired"
    RIGHTS_DENIED = "caption_public_rights_denied"
    FREE_POLICY_DENIED = "caption_free_policy_denied"
    FREE_QUOTA_EMPTY = "caption_free_quota_empty"
    METADATA_UNVERIFIED = "caption_metadata_unverified"
    PROOF_FAILED = "caption_proof_failed"


@dataclass(frozen=True)
class CaptionAdmission:
    authorization: tuple | None = field(repr=False)
    reason: AdmissionReason | None = None


@dataclass(frozen=True)
class CaptionRole:
    account_ref: str
    credential_sha256: str = field(repr=False)
    read_secret: object = field(repr=False)
    observe_at: datetime
    expires_at: datetime
    hard_zero: bool
    public_use: bool
    change_controlled: bool
    scope: str
    provider_slug: str = ""
    provider_pricing_zero: bool = False
    byok_disabled: bool = False
    public_key_label: str = field(default="", repr=False)

    def usable(self, rank, now):
        common = (
            type(self.account_ref) in (str,)
            and re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", self.account_ref)
            and type(self.credential_sha256) in (str,)
            and re.fullmatch(r"[0-9a-f]{64}", self.credential_sha256)
            and self.hard_zero is True
            and self.public_use is True
            and self.change_controlled is True
            and self.observe_at
            <= now
            < self.expires_at
            <= self.observe_at + timedelta(minutes=5)
        )
        return bool(
            common
            and (
                (rank == 1 and self.scope in GIGA_SCOPES)
                or (
                    rank == 2
                    and self.scope == "openrouter_zero_cap"
                    and self.byok_disabled is True
                    and self.provider_pricing_zero is True
                    and type(self.provider_slug) in (str,)
                    and re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", self.provider_slug)
                    and self.public_key_label
                )
            )
        )

    def secret(self):
        token = self.read_secret()
        if not (
            type(token) in (str,)
            and re.fullmatch(r"[!-~]{1,4096}", token)
            and compare_digest(digest(token.encode()), self.credential_sha256)
        ):
            raise CaptionDeniedError("caption_key_scope")
        return token


def _zero_pricing(obj):
    if type(obj) not in (dict,) or not {"prompt", "completion"} <= obj.keys():
        return False
    try:
        return all(
            type(x) in (str, int, float) and Decimal(str(x)) == 0 for x in obj.values()
        )
    except ArithmeticError:
        return False


def _unique(values):
    result = dict(values)
    if len(result) != len(values):
        raise CaptionDeniedError("ambiguous_openrouter_metadata")
    return result


class _MetadataTraceTransport(httpx.AsyncBaseTransport):
    def __init__(self, inner, traces):
        self._inner, self._traces = inner, traces
        self._entered = []

    async def handle_async_request(self, request):
        phase = {KEY_URL: Phase.OR_KEY, MODEL_URL: Phase.OR_MODEL}.get(str(request.url))
        trace = self._traces.get(phase)
        if trace is not None:
            self._entered.append(trace)
            trace.enter()
        try:
            response = await self._inner.handle_async_request(request)
        except BaseException as exc:
            if trace is not None:
                trace.failure(transport_reason(exc))
            raise
        if trace is not None:
            trace.headers(response)
            trace.wrap_response(response)
        return response

    async def aclose(self):
        try:
            await self._inner.aclose()
        except BaseException as exc:
            for trace in self._entered:
                trace.failure(
                    Reason.CANCELLED
                    if isinstance(exc, asyncio.CancelledError)
                    else Reason.TRANSPORT_CLOSE
                )
            raise
        else:
            for trace in self._entered:
                trace.transport_closed()


async def _open_metadata(factory, token, role, *, traces=None, parsers=None):
    inner = factory()
    if traces:
        inner = _MetadataTraceTransport(inner, traces)
    async with httpx.AsyncClient(
        transport=inner,
        trust_env=False,
        follow_redirects=False,
        timeout=httpx.Timeout(4),
    ) as client:

        async def read(url):
            async with client.stream(
                "GET",
                url,
                headers={
                    "Authorization": f"Bearer {token}",
                    "Cache-Control": "no-cache",
                    "Accept-Encoding": "identity",
                    "Accept": "application/json",
                },
            ) as r:
                from app.core.services.generation.free_only import FreeOnlyGuard

                if (
                    r.status_code != 200
                    or not FreeOnlyGuard._fresh(r)
                    or r.headers.get("content-encoding", "identity") != "identity"
                ):
                    raise CaptionDeniedError("openrouter_metadata")
                raw = bytearray()
                async for part in r.aiter_bytes(chunk_size=4096):
                    if len(raw) + len(part) > 32768:
                        raise CaptionDeniedError("openrouter_metadata")
                    raw.extend(part)
                phase = Phase.OR_KEY if url == KEY_URL else Phase.OR_MODEL
                try:
                    data = json.loads(raw, object_pairs_hook=_unique)["data"]
                except Exception:
                    if parsers is not None:
                        parsers[phase] = ParserOutcome.DENIED
                        trace = traces.get(phase)
                        if trace is not None:
                            trace.failure(Reason.PARSE)
                    raise
                if parsers is not None:
                    parsers[phase] = ParserOutcome.ACCEPTED
                return data

        key = await read(KEY_URL)
        counters = key["free_model_daily_requests"]
        remaining, used, limit = (counters[k] for k in ("remaining", "used", "limit"))
        if (
            key.get("label") != role.public_key_label
            or key.get("is_free_tier") is not True
            or any(
                type(key.get(k)) not in (int, float) or key[k] != 0
                for k in ("limit", "limit_remaining")
            )
            or any(type(v) not in (int,) or v < 0 for v in (remaining, used, limit))
            or remaining != max(0, limit - used)
        ):
            raise CaptionDeniedError("openrouter_zero_cap_unverified")
        if remaining == 0:
            if traces is not None:
                model_trace = traces.get(Phase.OR_MODEL)
                if model_trace is not None:
                    model_trace.failure(Reason.PRE_WIRE_DENIED)
                    parsers[Phase.OR_MODEL] = ParserOutcome.NOT_RUN
            raise CaptionDeniedError(AdmissionReason.FREE_QUOTA_EMPTY)
        model = await read(MODEL_URL)
        if model.get("id") != OPEN_MODEL or not _zero_pricing(model.get("pricing")):
            raise CaptionDeniedError("openrouter_exact_free_model_unverified")


@dataclass(frozen=True)
class CaptionChoice:
    rank: int
    route: str
    provider: str
    model: str
    account_ref: str

    def params(self):
        return dict(
            rank=self.rank,
            route=self.route,
            provider=self.provider,
            model=self.model,
            account=self.account_ref,
        )


class CaptionFallback:
    def __init__(
        self,
        account,
        giga,
        openrouter,
        factory,
        before_wire,
        *,
        clock=None,
        trace_scope=None,
        trace_sink=None,
    ):
        self._roles = (None, giga, openrouter)
        self._factory = factory
        self._before_wire = before_wire
        self._clock = clock or (lambda: datetime.now(UTC))
        self._trace_scope, self._trace_sink = trace_scope, trace_sink
        self._trace_owner = None
        self._metadata_traces, self._metadata_parsers = {}, {}
        self._inference_traces, self._inference_parsers = {}, {}
        self.choices = tuple(
            CaptionChoice(
                rank,
                route,
                provider,
                model,
                (
                    account
                    if rank == 0
                    else (
                        self._roles[rank].account_ref
                        if self._roles[rank]
                        else "unprovisioned"
                    )
                ),
            )
            for rank, (route, provider, model) in enumerate(RANKS)
        )
        self.profile_hash = digest(
            json.dumps(
                [
                    (
                        c.params(),
                        (
                            None
                            if r is None
                            else (r.credential_sha256, r.scope, r.provider_slug)
                        ),
                    )
                    for c, r in zip(self.choices, self._roles, strict=True)
                ],
                sort_keys=True,
                separators=(",", ":"),
            ).encode()
        )

    def bind_trace_claim(self, claim):
        scope = self._trace_scope
        if scope is None:
            return
        if (claim.due, claim.epoch) != (scope.due, scope.epoch) or (
            self._trace_owner is not None and self._trace_owner != claim.owner
        ):
            self._trace_scope = None
            self._trace_owner = None
            return
        self._trace_owner = claim.owner

    def _trace(self, phase, rank, *, admission=False, client_nonce=None):
        scope = self._trace_scope
        return make_trace(
            (
                scope.for_claim(self._trace_owner, 0, rank, admission=admission)
                if scope is not None
                else None
            ),
            phase,
            client_nonce=client_nonce,
            sink=self._trace_sink,
        )

    @staticmethod
    def _finish_traces(traces, parsers, authority, terminal):
        for phase, trace in traces.items():
            if trace is not None:
                trace.finish(
                    parser=parsers.get(phase, ParserOutcome.UNKNOWN),
                    authority=authority,
                    terminal=terminal,
                )
                trace.emit_once()

    def finish_admission_trace(self, authority, terminal):
        traces, self._metadata_traces = self._metadata_traces, {}
        parsers, self._metadata_parsers = self._metadata_parsers, {}
        self._finish_traces(traces, parsers, authority, terminal)

    def finish_inference_trace(self, authority, terminal):
        traces, self._inference_traces = self._inference_traces, {}
        parsers, self._inference_parsers = self._inference_parsers, {}
        self._finish_traces(traces, parsers, authority, terminal)

    def deadline(self, claim):
        return min(self._clock() + CAPTION_BUDGET, claim.due - IMAGE_RESERVE)

    async def authorize(self, rank):
        return (await self.admission(rank)).authorization

    async def admission(self, rank):
        role = self._roles[rank]
        if role is None:
            return CaptionAdmission(None, AdmissionReason.ROLE_MISSING)
        try:
            now = self._clock()
            if now >= role.expires_at:
                return CaptionAdmission(None, AdmissionReason.ROLE_EXPIRED)
            if role.public_use is False:
                return CaptionAdmission(None, AdmissionReason.RIGHTS_DENIED)
            if role.hard_zero is False:
                return CaptionAdmission(None, AdmissionReason.FREE_POLICY_DENIED)
            if not role.usable(rank, now):
                return CaptionAdmission(None, AdmissionReason.UNVERIFIED)
            await self._before_wire()
            token = role.secret()
            checked = self._clock()
        except Exception:
            return CaptionAdmission(None, AdmissionReason.PROOF_FAILED)
        if rank == 2:
            try:
                async with asyncio.timeout(7):
                    if self._trace_scope is not None and self._trace_sink is not None:
                        # Telemetry allocation must not affect metadata admission.
                        self._metadata_traces = {}
                        self._metadata_parsers = {}
                        try:
                            client_nonce = uuid4()
                            self._metadata_traces = {
                                phase: self._trace(
                                    phase, 2, admission=True, client_nonce=client_nonce
                                )
                                for phase in (Phase.OR_KEY, Phase.OR_MODEL)
                            }
                        except Exception:
                            self._metadata_traces = {}
                    if any(self._metadata_traces.values()):
                        await _open_metadata(
                            self._factory,
                            token,
                            role,
                            traces=self._metadata_traces,
                            parsers=self._metadata_parsers,
                        )
                    else:
                        await _open_metadata(self._factory, token, role)
            except CaptionDeniedError as exc:
                reason = (
                    AdmissionReason.FREE_QUOTA_EMPTY
                    if exc.args == (AdmissionReason.FREE_QUOTA_EMPTY,)
                    else AdmissionReason.METADATA_UNVERIFIED
                )
                return CaptionAdmission(None, reason)
            except Exception:
                return CaptionAdmission(None, AdmissionReason.METADATA_UNVERIFIED)
        end = (
            min(role.expires_at, checked + timedelta(seconds=10))
            if rank == 2
            else role.expires_at
        )
        observed = self._clock()
        if observed >= role.expires_at:
            return CaptionAdmission(None, AdmissionReason.ROLE_EXPIRED)
        if observed >= end:
            return CaptionAdmission(None, AdmissionReason.PROOF_FAILED)
        return CaptionAdmission((token, end))

    async def infer(
        self, choice, prompt, auth, deadline, observation, *, caption_version=1
    ):
        phase = Phase.GIGA_COMPLETION if choice.rank == 1 else Phase.OR_COMPLETION
        self._inference_traces = {phase: self._trace(phase, choice.rank)}
        if choice.rank == 1:
            self._inference_traces[Phase.GIGA_OAUTH] = self._trace(Phase.GIGA_OAUTH, 1)
        self._inference_parsers = {}
        try:
            result = await self._infer(
                choice,
                prompt,
                auth,
                deadline,
                observation,
                caption_version=caption_version,
            )
            self._inference_parsers[phase] = ParserOutcome.ACCEPTED
            return result
        except CaptionContractError:
            self._inference_parsers[phase] = ParserOutcome.DENIED
            trace = self._inference_traces.get(phase)
            if trace is not None:
                trace.failure(Reason.PARSE)
            raise
        except credential_text.CredentialRouteError as exc:
            actual_phase = (
                phase
                if observation.handler_entered or choice.rank != 1
                else Phase.GIGA_OAUTH
            )
            # Only exact closed parser failures from the existing credential
            # adapter are observed; no exception text leaves the process.
            if exc.args in (
                ("invalid_access_token",),
                ("invalid_token_expiry",),
                ("invalid_upstream_json",),
                ("no_complete_text",),
            ):
                trace = self._inference_traces.get(actual_phase)
                if trace is not None and trace.entered:
                    self._inference_parsers[actual_phase] = ParserOutcome.DENIED
                    trace.failure(Reason.PARSE)
            raise
        except asyncio.CancelledError:
            for trace in self._inference_traces.values():
                if trace is not None:
                    trace.failure(Reason.CANCELLED)
            raise
        finally:
            if choice.rank == 1 and observation.handler_entered:
                self._inference_parsers[Phase.GIGA_OAUTH] = ParserOutcome.ACCEPTED

    async def _infer(
        self, choice, prompt, auth, deadline, observation, *, caption_version=1
    ):
        token, proof_end = auth
        role = self._roles[choice.rank]
        seen = set()

        async def before():
            await self._before_wire()
            if self._clock() >= min(deadline, proof_end) or not role.usable(
                choice.rank, self._clock()
            ):
                raise CaptionDeniedError("caption_deadline")

        oauth_trace = self._inference_traces.get(Phase.GIGA_OAUTH)

        class Fixed(_ObservedGenerationTransport):
            async def handle_async_request(self, request):
                target = str(request.url)
                allowed = (
                    (
                        credential_text.GIGACHAT_OAUTH_URL,
                        credential_text.GIGACHAT_CHAT_URL,
                    )
                    if choice.rank == 1
                    else (CHAT_URL,)
                )
                if request.method != "POST" or target not in allowed or target in seen:
                    raise CaptionDeniedError("caption_request_scope")
                seen.add(target)
                if choice.rank == 1 and target == credential_text.GIGACHAT_OAUTH_URL:
                    # OAuth metadata is not the actual inference handler.
                    await before()
                    inner = self._factory()
                    if oauth_trace is not None:
                        oauth_trace.enter()
                    try:
                        reply = await inner.handle_async_request(request)
                    except BaseException as exc:
                        if oauth_trace is not None:
                            oauth_trace.failure(transport_reason(exc))
                        try:
                            await inner.aclose()
                        except BaseException as close_exc:
                            if oauth_trace is not None:
                                oauth_trace.failure(
                                    Reason.CANCELLED
                                    if isinstance(close_exc, asyncio.CancelledError)
                                    else Reason.TRANSPORT_CLOSE
                                )
                            raise
                        else:
                            if oauth_trace is not None:
                                oauth_trace.transport_closed()
                        raise
                    if oauth_trace is not None:
                        oauth_trace.headers(reply)
                        oauth_trace.wrap_response(reply)
                    # Keep same transport alive until the OAuth result has
                    # been consumed by the fixed credential adapter.
                    self._oauth_inner = inner
                    return reply
                return await super().handle_async_request(request)

            async def aclose(self):
                await super().aclose()
                oauth = getattr(self, "_oauth_inner", None)
                if oauth is not None:
                    try:
                        await oauth.aclose()
                    except BaseException as exc:
                        if oauth_trace is not None:
                            oauth_trace.failure(
                                Reason.CANCELLED
                                if isinstance(exc, asyncio.CancelledError)
                                else Reason.TRANSPORT_CLOSE
                            )
                        raise
                    else:
                        if oauth_trace is not None:
                            oauth_trace.transport_closed()
                    self._oauth_inner = None

        # The nested class owns an explicit parent-independent factory.
        transport = Fixed(
            self._factory,
            before,
            observation,
            self._inference_traces.get(
                Phase.GIGA_COMPLETION if choice.rank == 1 else Phase.OR_COMPLETION
            ),
        )
        if choice.rank == 1:
            val = await credential_text.gigachat_text(
                prompt,
                token,
                scope=role.scope,
                daily_caption=caption_version == 2,
                transport=transport,
                policy=lambda provider, model, scope: (provider, model, scope)
                == ("gigachat", choice.model, role.scope)
                and self._clock() < min(deadline, proof_end)
                and role.usable(choice.rank, self._clock()),
            )
        else:
            body = await credential_text._post(
                CHAT_URL,
                headers={"Authorization": f"Bearer {token}"},
                transport=transport,
                payload={
                    "model": OPEN_MODEL,
                    "messages": [{"role": "user", "content": prompt}],
                    "max_tokens": 160,
                    "stream": False,
                    "provider": {
                        "only": [role.provider_slug],
                        "allow_fallbacks": False,
                        "require_parameters": True,
                        "max_price": {"prompt": 0, "completion": 0},
                    },
                },
            )
            if caption_version == 2:
                if body.get("model") != OPEN_MODEL:
                    raise CaptionContractError("caption_shape")
                return choice_caption(body).encode("utf-8")
            if (
                body.get("model") != OPEN_MODEL
                or body["choices"][0]["finish_reason"] != "stop"
            ):
                raise CaptionDeniedError("openrouter_response_scope")
            val = body["choices"][0]["message"]["content"]
        return item_bytes(0, val, caption_version=caption_version)


def caption_role(raw, read_secret):
    """Parse only the fixed, independently attested queue-only role shape."""
    required = {
        "account_ref",
        "credential_sha256",
        "observe_at",
        "expires_at",
        "hard_zero",
        "public_use",
        "change_controlled",
        "scope",
    }
    optional = {
        "provider_slug",
        "provider_pricing_zero",
        "byok_disabled",
        "public_key_label",
    }
    if (
        type(raw) not in (dict,)
        or not required <= raw.keys()
        or raw.keys() - required - optional
    ):
        return None
    try:
        values = dict(raw)
        for key in ("observe_at", "expires_at"):
            stamp = datetime.fromisoformat(values[key])
            if stamp.utcoffset() != timedelta(0):
                return None
            values[key] = stamp
        return CaptionRole(read_secret=read_secret, **values)
    except (TypeError, ValueError):
        return None
