"""Bounded best-effort process-local telemetry, never a dispatch authority."""

import json
import re
import time
from collections import deque
from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID, uuid4

import httpx

_RELEASE = re.compile(r"[0-9a-f]{40}")
_IMAGE = re.compile(r"sha256:[0-9a-f]{64}")
_MAX_GAP = (1 << 53) - 1
# Exact identity only: a hostile subtype's metaclass equality must never run.
_INT = int
_STR = str
_UNSET = object()


class Mode(StrEnum):
    SYNTHETIC_FIXTURE = "synthetic_fixture"
    RUNTIME_REAL = "runtime_real"
    PRE_WIRE_DENIED = "pre_wire_denied"


class Route(StrEnum):
    MODELSCOPE_RANKED = "modelscope_ai_ranked"
    MODELSCOPE_LEGACY = "modelscope_single"
    GIGACHAT_PERS = "gigachat_pers"
    QUEUE = "queue"
    CF_CAPTION = "cf_glm_flash"
    CF_IMAGE = "cf_flux_klein"
    CF_BILLING = "cf_billing_subscriptions"
    VK_QUEUE = "vk_queue"


class Model(StrEnum):
    QWEN = "Qwen/Qwen-Image"
    QWEN_TURBO = "Qwen/Qwen-Image-2.1-Turbo"
    Z_IMAGE = "Tongyi-MAI/Z-Image-Turbo"
    IDEOGRAM = "ideogram-ai-community/ideogram-4-fp8"
    GIGA_LITE = "GigaChat-2"
    GIGA_PRO = "GigaChat-2-Pro"
    GIGA_MAX = "GigaChat-2-Max"
    GIGA_ULTRA = "GigaChat-3-Ultra"
    CF_GLM = "@cf/zai-org/glm-4.7-flash"
    CF_KLEIN = "@cf/black-forest-labs/flux-2-klein-4b"


class Stage(StrEnum):
    OPERATION = "operation"
    ADMISSION = "admission"
    RESERVE = "reserve"
    HANDOFF = "handoff"
    SUBMIT = "submit"
    RECEIPT = "receipt"
    POLL = "poll"
    DOWNLOAD = "download"
    FORMAT = "format"
    WINNER = "winner"
    OAUTH = "oauth"
    COMPLETION = "completion"
    INSTALL = "install"
    RETIRE = "retire"
    DEPLOYMENT = "deployment"
    LOCAL_SEAL = "local_seal"
    WINDOW = "window"
    CLAIM = "claim"
    RECIPE = "recipe"
    GENERATION = "generation"
    SWEEP = "sweep"
    SEQUENCE = "sequence"
    CHILD = "child"
    BILLING_MARKER = "billing_marker"
    BILLING_CACHE = "billing_cache"
    BILLING_SUBSCRIPTION = "billing_subscription"
    CF_CAPTION = "cf_caption"
    CF_IMAGE = "cf_image"
    VK_BROKER = "vk_broker"
    VK_USER = "vk_user"
    VK_CAPABILITY = "vk_capability"
    VK_GRANT = "vk_grant"
    VK_TEMP = "vk_temp"
    VK_SAVE = "vk_save"
    VK_WALL = "vk_wall"
    VK_READ = "vk_read"
    VK_RECONCILE = "vk_reconcile"


VK_ONLY_STAGES = frozenset(
    {
        Stage.VK_BROKER,
        Stage.VK_USER,
        Stage.VK_CAPABILITY,
        Stage.VK_GRANT,
        Stage.VK_TEMP,
        Stage.VK_SAVE,
        Stage.VK_WALL,
        Stage.VK_READ,
        Stage.VK_RECONCILE,
    }
)


def valid_vk_observation_labels(route, model, stage):
    """Call only on exact closed enums; legacy routes keep their labels."""
    return (route is Route.VK_QUEUE or stage not in VK_ONLY_STAGES) and (
        route is not Route.VK_QUEUE or model is None
    )


class Signal(StrEnum):
    STARTED = "started"
    DENIED = "denied"
    HANDLER_ENTERED = "handler_entered"
    TRANSPORT_INTERRUPTED = "transport_interrupted"
    HEADERS_RECEIVED = "headers_received"
    BODY_COMPLETE = "body_complete"
    PARSED = "parsed"
    DURABLE_COMMIT_ACK = "durable_commit_ack"
    KNOWN_DURABLE_RECEIPT = "known_durable_receipt"
    UNKNOWN = "unknown"
    DEFINITIVE_REJECT = "definitive_reject"
    PROOF_CHECKED = "proof_checked"


class Reason(StrEnum):
    AUTHORITY = "authority"
    DEADLINE = "deadline"
    NO_WIRE = "no_wire"
    UNRESOLVED = "unresolved"
    INVALID = "invalid"
    DUPLICATE = "duplicate"
    FAILED = "failed"
    CONFLICT = "conflict"
    BEFORE_WINDOW = "before_window"
    EXPIRED = "expired"
    INACTIVE = "inactive"
    NOT_CLAIMED = "not_claimed"
    STALE = "stale"
    FREE_CAP = "free_cap"
    MISSED = "missed"
    PREP_UNKNOWN = "prep_unknown"
    UPLOAD_UNKNOWN = "upload_unknown"
    INTENT_UNKNOWN = "intent_unknown"
    ACK_UNKNOWN = "ack_unknown"
    PREDECESSOR = "predecessor"


class Method(StrEnum):
    POST = "POST"
    GET = "GET"


@dataclass(frozen=True)
class Scope:
    operation: UUID
    epoch: int
    occurrence: UUID | None = None
    attempt: UUID | None = None
    frame: int | None = None
    rank: int | None = None

    def valid(self):
        return (
            type(self.operation) is UUID
            and bool(self.operation.int)
            and type(self.epoch) is _INT
            and 1 <= self.epoch < 2**31
            and all(
                value is None or (type(value) is UUID and value.int)
                for value in (self.occurrence, self.attempt)
            )
            and (self.frame is None) == (self.rank is None)
            and (
                self.frame is None
                or (
                    type(self.frame) is _INT
                    and 0 <= self.frame < 4
                    and type(self.rank) is _INT
                    and 0 <= self.rank < 3
                )
            )
        )


def _safe_num(value, low, high):
    return type(value) is _INT and low <= value <= high


@dataclass(frozen=True, slots=True)
class StorageScope:
    """Opaque exact target placement from trusted sidecar composition."""

    target: UUID
    epoch: int

    def valid(self):
        return (
            type(self.target) is UUID
            and bool(self.target.int)
            and _safe_num(self.epoch, 1, 2**31 - 1)
        )


class Channel:
    """Drain from the owning event loop outside dispatch; bounded drop accounting.

    No emitter callbacks, locks, I/O, task creation, executor or DB writes.
    Full buffers never replace previously observed records. A dropped or missing
    observation cannot establish that the domain attempt did not occur.
    """

    __slots__ = (
        "_sha",
        "_oci",
        "_session",
        "_origin",
        "_seq",
        "_drop",
        "_rows",
        "_cap",
        "_storage_scope",
    )

    def __init__(
        self, release_sha, *, installed_oci=None, capacity=256, storage_scope=None
    ):
        if (
            type(release_sha) is not _STR
            or not _RELEASE.fullmatch(release_sha)
            or (
                installed_oci is not None
                and (
                    type(installed_oci) is not _STR
                    or not _IMAGE.fullmatch(installed_oci)
                )
            )
            or (
                storage_scope is not None
                and (
                    type(storage_scope) is not StorageScope or not storage_scope.valid()
                )
            )
            or not _safe_num(capacity, 1, 4096)
        ):
            raise ValueError("invalid_observation_configuration")
        self._sha, self._oci = release_sha, installed_oci
        self._session, self._origin = uuid4(), time.monotonic_ns()
        self._seq, self._drop = 0, 0
        self._rows, self._cap = deque(), capacity
        self._storage_scope = storage_scope

    @property
    def storage_scope(self):
        return self._storage_scope

    @property
    def storage_fingerprint(self):
        return self._sha, self._oci

    def _emit(self, scope, route, model, stage, signal, mode, reason, method, status):
        try:
            if not (
                type(scope) is Scope
                and scope.valid()
                and (
                    self._storage_scope is None
                    or scope.epoch == self._storage_scope.epoch
                )
                and type(route) is Route
                and (model is None or type(model) is Model)
                and type(stage) is Stage
                and valid_vk_observation_labels(route, model, stage)
                and type(signal) is Signal
                and (mode is None or type(mode) is Mode)
                and (reason is None or type(reason) is Reason)
                and (method is None or type(method) is Method)
                and (status is None or _safe_num(status, 100, 599))
                and (status is None or signal is Signal.HEADERS_RECEIVED)
                and (
                    signal not in (Signal.HANDLER_ENTERED, Signal.HEADERS_RECEIVED)
                    or (method is not None and mode is not Mode.PRE_WIRE_DENIED)
                )
            ):
                return
            if self._seq == _MAX_GAP or len(self._rows) >= self._cap:
                self._drop = min(self._drop + 1, _MAX_GAP)
                return
            t = time.time_ns() // 1_000_000
            monotonic = (time.monotonic_ns() - self._origin) // 1_000_000
            self._seq += 1
            self._rows.append(
                json.dumps(
                    {
                        "v": 1,
                        "seq": self._seq,
                        "session": self._session.hex,
                        "release_sha": self._sha,
                        "installed_oci": self._oci,
                        "utc_epoch_ms": t,
                        "elapsed_ms_same_process": (
                            monotonic if _safe_num(monotonic, 0, _MAX_GAP) else None
                        ),
                        "operation": scope.operation.hex,
                        "occurrence": (
                            scope.occurrence.hex if scope.occurrence else None
                        ),
                        "epoch": scope.epoch,
                        "attempt": scope.attempt.hex if scope.attempt else None,
                        "frame": scope.frame,
                        "rank": scope.rank,
                        "route": route,
                        "model": model,
                        "stage": stage,
                        "signal": signal,
                        "mode": mode,
                        "reason": reason,
                        "method": method,
                        "http_status": status,
                    },
                    separators=(",", ":"),
                    ensure_ascii=True,
                )
            )
        except Exception:
            self._drop = min(self._drop + 1, _MAX_GAP)

    def drain(self):
        """Return ordered encoded evidence and exact local drop increment."""
        records, drops = tuple(self._rows), self._drop
        self._rows.clear()
        self._drop = 0
        return records, drops


@dataclass(frozen=True)
class Observer:
    channel: Channel
    scope: Scope
    route: Route
    model: Model | None = None
    mode: Mode | None = None

    def emit(self, stage, signal, *, reason=None, method=None, status=None):
        if type(self.channel) is Channel:
            self.channel._emit(
                self.scope,
                self.route,
                self.model,
                stage,
                signal,
                self.mode,
                reason,
                method,
                status,
            )


def emit(obs, stage, signal, **fields):
    try:
        if type(obs) is Observer:
            obs.emit(stage, signal, **fields)
    except Exception:
        # Optional evidence never masks a domain outcome or real cancellation.
        pass


def bind(obs, *, scope=None, route=None, model=None, mode=_UNSET):
    if type(obs) is Observer and type(obs.channel) is Channel:
        return Observer(
            obs.channel,
            obs.scope if scope is None else scope,
            obs.route if route is None else route,
            obs.model if model is None else model,
            obs.mode if mode is _UNSET else mode,
        )
    return None


def bind_scope(obs, operation, epoch, *, route=None, frame=None, rank=None, model=None):
    try:
        if (
            type(obs) is not Observer
            or type(obs.scope) is not Scope
            or type(operation) is not UUID
            or type(epoch) is not _INT
            or (frame is not None and type(frame) is not _INT)
            or (rank is not None and type(rank) is not _INT)
            or not obs.scope.valid()
            or obs.scope.operation != operation
            or obs.scope.epoch != epoch
            or (
                obs.scope.frame is not None
                and (obs.scope.frame, obs.scope.rank) != (frame, rank)
            )
        ):
            return None
        scope = Scope(
            operation, epoch, obs.scope.occurrence, obs.scope.attempt, frame, rank
        )
        return bind(obs, scope=scope, route=route, model=model)

    except Exception:
        return None


def model_for(value):
    """Unknown model metadata never changes the domain call or its authority."""
    try:
        return Model(value) if type(value) is _STR else None
    except ValueError:
        return None


def transport_mode(transport):
    if type(transport) is httpx.MockTransport:
        return Mode.SYNTHETIC_FIXTURE
    if transport is None or type(transport) is httpx.AsyncHTTPTransport:
        return Mode.RUNTIME_REAL
    return None


class _ObservedTransport(httpx.AsyncBaseTransport):
    def __init__(self, transport, obs, stage, method):
        self._inner, self._obs, self._stage, self._method = (
            transport,
            obs,
            stage,
            method,
        )

    async def __aenter__(self):
        await self._inner.__aenter__()
        # AsyncClient owns and continues using its configured transport.
        return self

    async def __aexit__(self, exc_type, exc_value, traceback):
        return await self._inner.__aexit__(exc_type, exc_value, traceback)

    async def handle_async_request(self, request):
        obs = self._obs
        try:
            if (
                type(request.method) is not _STR
                or type(self._method) is not Method
                or request.method != self._method.value
            ):
                obs = None
        except Exception:
            obs = None
        emit(obs, self._stage, Signal.HANDLER_ENTERED, method=self._method)
        try:
            response = await self._inner.handle_async_request(request)
        except BaseException:
            emit(
                obs, self._stage, Signal.TRANSPORT_INTERRUPTED, reason=Reason.UNRESOLVED
            )
            raise
        try:
            emit(
                obs,
                self._stage,
                Signal.HEADERS_RECEIVED,
                method=self._method,
                status=response.status_code,
            )
        except Exception:
            pass
        return response

    async def aclose(self):
        await self._inner.aclose()


def observed_transport(transport, obs, stage, method):
    try:
        if type(obs) is not Observer:
            return transport
        inner = (
            transport
            if transport is not None
            else httpx.AsyncHTTPTransport(retries=0, verify=True, trust_env=False)
        )
        return _ObservedTransport(
            inner,
            Observer(
                obs.channel, obs.scope, obs.route, obs.model, transport_mode(transport)
            ),
            stage,
            method,
        )
    except Exception:
        return transport


class PhysicalSource(StrEnum):
    """Selected by the trusted transport composition, never by request metadata."""

    FIXTURE = "fixture"
    VERIFIED_DIRECT_TLS = "verified_direct_tls"


def physical_mode(source, transport, *, release_verified=False):
    """Unknown wrappers cannot attest real or fixture dispatch.

    Use the actual delegate below the authorized boundary and an explicit
    composition source. No inspection, transport construction or wire work.
    """
    if source is PhysicalSource.FIXTURE and type(transport) is httpx.MockTransport:
        return Mode.SYNTHETIC_FIXTURE
    if (
        source is PhysicalSource.VERIFIED_DIRECT_TLS
        and release_verified is True
        and type(transport) is httpx.AsyncHTTPTransport
    ):
        return Mode.RUNTIME_REAL
    return None
