"""Private, explicitly admitted provider experiments, not production fallbacks."""

import asyncio
import hashlib
import json
import os
import re
import ssl
import stat
import time
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass, field
from threading import Lock
from types import MappingProxyType
from typing import Any
from uuid import uuid4

import httpx

from ..observation import (
    Method,
    Mode,
    Reason,
    Route,
    Signal,
    Stage,
    bind,
    emit,
    model_for,
    observed_transport,
    transport_mode,
)
from .text import (
    GIGACHAT_CHAT_URL,
    GIGACHAT_OAUTH_URL,
    MAX_RESPONSE,
    CredentialRouteError,
    _credential,
    _text_input,
)

PERS = "GIGACHAT_API_PERS"


# Private experiment wire seam. Do not change the native public credential text
# adapter or use this observer as publication/dispatch authority.
async def _experiment_post(
    url: str,
    *,
    headers: dict[str, str],
    transport: httpx.AsyncBaseTransport | None,
    payload: dict[str, Any] | None = None,
    form: dict[str, str] | None = None,
    _obs=None,
    _stage=None,
) -> dict[str, Any]:
    try:
        async with asyncio.timeout(35):
            async with httpx.AsyncClient(
                timeout=httpx.Timeout(30, connect=5),
                transport=observed_transport(transport, _obs, _stage, Method.POST),
                trust_env=False,
                follow_redirects=False,
            ) as client:
                async with client.stream(
                    "POST",
                    url,
                    headers={
                        **headers,
                        "Accept": "application/json",
                        "Accept-Encoding": "identity",
                    },
                    json=payload,
                    data=form,
                ) as response:
                    if not response.is_success:
                        raise CredentialRouteError("upstream_http_error")
                    if (
                        response.headers.get("content-encoding", "identity").lower()
                        != "identity"
                    ):
                        raise CredentialRouteError("unexpected_content_encoding")
                    body = bytearray()
                    async for chunk in response.aiter_raw(chunk_size=16384):
                        if len(body) + len(chunk) > MAX_RESPONSE:
                            raise CredentialRouteError("response_too_large")
                        body.extend(chunk)
                    emit(_obs, _stage, Signal.BODY_COMPLETE)
                    result = json.loads(body)
                    if isinstance(result, dict):
                        emit(_obs, _stage, Signal.PARSED)
                        return result
    except CredentialRouteError:
        raise
    except (httpx.HTTPError, TimeoutError, OSError):
        reason = "upstream_transport_error"
    except (ValueError, RecursionError):
        reason = "invalid_upstream_json"
    else:
        reason = "invalid_upstream_json"
    raise CredentialRouteError(reason)


@dataclass(frozen=True)
class ExperimentRoute:
    provider: str
    model: str
    bucket: str
    documented_tokens: int | None
    private_only: bool = True
    enabled_by_default: bool = False


EXPERIMENTS = MappingProxyType(
    {
        model: ExperimentRoute(provider, model, bucket, tokens)
        for provider, model, bucket, tokens in (
            ("gigachat", "GigaChat-2", "lite", 250_000_000),
            ("gigachat", "GigaChat-2-Pro", "pro", 40_000_000),
            ("gigachat", "GigaChat-2-Max", "max", 25_000_000),
            ("gigachat", "GigaChat-3-Ultra", "ultra", 50_000_000),
            ("modelscope", "Tongyi-MAI/Z-Image-Turbo", "z-image", None),
            ("modelscope", "Qwen/Qwen-Image", "qwen-image", None),
            ("modelscope", "Qwen/Qwen-Image-2.1-Turbo", "research", None),
            (
                "modelscope",
                "ideogram-ai-community/ideogram-4-fp8",
                "private-noncommercial",
                None,
            ),
        )
    }
)


@dataclass(frozen=True)
class ProtectedAccount:
    """Trusted server-resolved credential, never loaded from request payload."""

    provider: str
    identity: str
    key: str = field(repr=False)


@dataclass(frozen=True)
class Admission:
    provider: str
    identity: str
    model: str
    phase: str
    audience: str
    enabled: bool
    verified_free_hard_stop: bool
    verified_rights: bool
    lease_active: bool
    expires_at: float


Policy = Callable[[ProtectedAccount, ExperimentRoute, str], Admission | None]


@dataclass(frozen=True)
class ExperimentPolicy:
    evaluate: Policy
    clock: Callable[[], float] = time.time

    def require(self, account, route, phase, audience):
        try:
            proof = (
                self.evaluate(account, route, phase) if audience == "private" else None
            )
            if (
                type(proof) is Admission
                and (
                    proof.provider,
                    proof.identity,
                    proof.model,
                    proof.phase,
                    proof.audience,
                )
                == (account.provider, account.identity, route.model, phase, audience)
                and proof.enabled is True
                and proof.verified_free_hard_stop is True
                and proof.verified_rights is True
                and proof.lease_active is True
                and type(proof.expires_at) in (float, int)
                and self.clock() < proof.expires_at <= self.clock() + 300
            ):
                return
        except Exception:
            pass
        raise CredentialRouteError("generation_not_authorized")


def _route(provider, model, account, policy, audience, phase):
    try:
        if (
            type(model) in (str,)
            and type(account) is ProtectedAccount
            and type(policy) is ExperimentPolicy
        ):
            route = EXPERIMENTS.get(model)
            if (
                route
                and route.provider == provider == account.provider
                and re.fullmatch(r"[a-zA-Z0-9._:-]{1,128}", account.identity)
            ):
                policy.require(account, route, phase, audience)
                return route
    except Exception:
        pass
    raise CredentialRouteError("generation_not_authorized")


_OFFICIAL_CA_DER_SHA256 = (
    "d26d2d0231b7c39f92cc738512ba54103519e4405d68b5bd703e9788ca8ecf31"
)
_CA_MAX = 32768
_PEM = re.compile(
    rb"-----BEGIN CERTIFICATE-----\r?\n[A-Za-z0-9+/=\r\n]+-----END CERTIFICATE-----\r?\n?"
)


def _ca_stamp(info):
    return (
        info.st_dev,
        info.st_ino,
        info.st_mode,
        info.st_uid,
        info.st_nlink,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


def _ca_transport(ca_path):
    try:
        # Never reopen the path in OpenSSL; only load the pinned bytes read
        # from a stable, protected regular file.
        fd = os.open(
            ca_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK
        )
        try:
            before = os.fstat(fd)
            if (
                not stat.S_ISREG(before.st_mode)
                or before.st_uid not in (0, os.geteuid())
                or before.st_mode & 0o022
                or before.st_nlink != 1
                or not 1 <= before.st_size <= _CA_MAX
            ):
                raise ValueError
            with os.fdopen(os.dup(fd), "rb") as stream:
                raw = stream.read(before.st_size + 1)
            if (
                len(raw) != before.st_size
                or _ca_stamp(before) != _ca_stamp(os.fstat(fd))
                or _ca_stamp(before)
                != _ca_stamp(os.stat(ca_path, follow_symlinks=False))
                or not _PEM.fullmatch(raw)
            ):
                raise ValueError
        finally:
            os.close(fd)
        pem = raw.decode("ascii")
        der = ssl.PEM_cert_to_DER_cert(pem.strip())
        if hashlib.sha256(der).hexdigest() != _OFFICIAL_CA_DER_SHA256:
            raise ValueError
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.load_verify_locations(cadata=pem)
        return httpx.AsyncHTTPTransport(verify=context, trust_env=False, retries=0)
    except (OSError, ValueError, TypeError):
        raise CredentialRouteError("approved_ca_unavailable") from None


_STREAM_GUARD = Lock()
_ACTIVE_ACCOUNTS: set[str] = set()


@contextmanager
def _one_account_stream(account_id):
    # Local exclusion also spans threads/event loops; the mandatory trusted
    # lease must provide corresponding exclusion across service processes.
    with _STREAM_GUARD:
        if account_id in _ACTIVE_ACCOUNTS:
            raise CredentialRouteError("generation_account_busy")
        _ACTIVE_ACCOUNTS.add(account_id)
    try:
        yield
    finally:
        with _STREAM_GUARD:
            _ACTIVE_ACCOUNTS.remove(account_id)


async def gigachat_pers(
    prompt,
    model,
    account,
    *,
    policy=None,
    audience="private",
    ca_path=None,
    transport_factory=None,
    clock=time.time,
    _obs=None,
):
    """Selected PERS ID only. Trusted policy must hold the single-account lease."""
    _obs = bind(_obs, route=Route.GIGACHAT_PERS, mode=None)
    try:
        route = _route("gigachat", model, account, policy, audience, "oauth")
    except CredentialRouteError:
        emit(
            bind(_obs, mode=Mode.PRE_WIRE_DENIED),
            Stage.OAUTH,
            Signal.DENIED,
            reason=Reason.AUTHORITY,
        )
        raise
    _obs = bind(_obs, model=model_for(model))
    _text_input(prompt)
    try:
        key = _credential(account.key, "invalid_authorization_key")
    except CredentialRouteError:
        emit(
            bind(_obs, mode=Mode.PRE_WIRE_DENIED),
            Stage.OAUTH,
            Signal.DENIED,
            reason=Reason.AUTHORITY,
        )
        raise
    factory = transport_factory or (lambda: _ca_transport(ca_path))
    stage = Stage.OAUTH
    phase_obs = _obs
    boundary = "prewire"
    try:
        with _one_account_stream(account.identity):
            async with asyncio.timeout(60):
                oauth_headers = {"Authorization": f"Basic {key}", "RqUID": str(uuid4())}
                oauth_form = {"scope": PERS}
                transport = factory()
                phase_obs = bind(_obs, mode=transport_mode(transport))
                boundary = "request"
                auth = await _experiment_post(
                    GIGACHAT_OAUTH_URL,
                    headers=oauth_headers,
                    form=oauth_form,
                    transport=transport,
                    _obs=phase_obs,
                    _stage=stage,
                )
                boundary = "oauth_validate"
                token = _credential(auth.get("access_token"), "invalid_access_token")
                expires = auth.get("expires_at")
                if type(expires) not in (int,) or expires > 10**13:
                    raise CredentialRouteError("invalid_token_expiry")
                seconds = expires / 1000 if expires > 10**12 else expires
                now = clock()
                if not now < seconds <= now + 1860:
                    raise CredentialRouteError("invalid_token_expiry")
                emit(phase_obs, Stage.OAUTH, Signal.PROOF_CHECKED)
                stage = Stage.COMPLETION
                phase_obs = _obs
                boundary = "prewire"
                policy.require(account, route, "completion", audience)
                completion_headers = {"Authorization": f"Bearer {token}"}
                transport = factory()
                phase_obs = bind(_obs, mode=transport_mode(transport))
                boundary = "request"
                result = await _experiment_post(
                    GIGACHAT_CHAT_URL,
                    headers=completion_headers,
                    transport=transport,
                    _obs=phase_obs,
                    _stage=stage,
                    payload={
                        "model": model,
                        "messages": [{"role": "user", "content": prompt}],
                        "max_tokens": 512,
                        "stream": False,
                    },
                )
    except TimeoutError:
        emit(phase_obs, stage, Signal.UNKNOWN, reason=Reason.UNRESOLVED)
        raise CredentialRouteError("upstream_transport_error") from None
    except CredentialRouteError:
        if boundary == "prewire":
            emit(
                bind(_obs, mode=Mode.PRE_WIRE_DENIED),
                stage,
                Signal.DENIED,
                reason=Reason.AUTHORITY,
            )
        elif boundary == "oauth_validate":
            emit(phase_obs, stage, Signal.DEFINITIVE_REJECT, reason=Reason.INVALID)
        else:
            emit(phase_obs, stage, Signal.UNKNOWN, reason=Reason.UNRESOLVED)
        raise
    try:
        choice = result["choices"][0]
        text = choice["message"]["content"]
        if choice["finish_reason"] == "stop" and isinstance(text, str) and text.strip():
            emit(phase_obs, Stage.COMPLETION, Signal.PROOF_CHECKED)
            return text
    except (IndexError, KeyError, TypeError):
        pass
    emit(phase_obs, Stage.COMPLETION, Signal.DEFINITIVE_REJECT, reason=Reason.INVALID)
    raise CredentialRouteError("no_complete_text")


async def modelscope_submit(
    model, account, *, policy=None, audience="private", _obs=None
):
    """Fail closed until the durable submit-intent/ACK store is approved."""
    _route("modelscope", model, account, policy, audience, "submit")
    emit(
        bind(_obs, route=Route.MODELSCOPE_LEGACY, mode=Mode.PRE_WIRE_DENIED),
        Stage.ADMISSION,
        Signal.DENIED,
        reason=Reason.NO_WIRE,
    )
    raise CredentialRouteError("durable_submit_unavailable")
