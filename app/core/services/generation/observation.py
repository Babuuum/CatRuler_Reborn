"""Pilot-bounded inert evidence codec; no provider dispatch or authority."""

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
    QUEUE = "queue"
    CF_CAPTION = "cf_caption"
    CF_IMAGE = "cf_image"
    GIGACHAT = "gigachat"
    OPENROUTER = "openrouter"
    BILLING = "billing"
    PHOTO_BROKER = "photo_broker"
    VK = "vk"


class Model(StrEnum):
    CF_CAPTION = "@cf/zai-org/glm-4.7-flash"
    CF_IMAGE = "@cf/black-forest-labs/flux-2-klein-4b"
    GIGACHAT = "GigaChat-2"
    OPENROUTER = "z-ai/glm-5.3:free"


class Stage(StrEnum):
    OPERATION = "operation"
    SCHEDULE = "schedule"
    DEPLOYMENT = "deployment"
    SELECT = "select"
    CHILD = "child"
    ADMISSION = "admission"
    CLAIM = "claim"
    RESERVE = "reserve"
    HANDOFF = "handoff"
    RECIPE = "recipe"
    MANIFEST = "manifest"
    SUBMIT = "submit"
    RECEIPT = "receipt"
    FORMAT = "format"
    WINNER = "winner"
    OAUTH = "oauth"
    COMPLETION = "completion"
    KEY_METADATA = "key_metadata"
    MODEL_METADATA = "model_metadata"
    BILLING_MARKER = "billing_marker"
    BILLING_SUBSCRIPTIONS = "billing_subscriptions"
    PHOTO_SNAPSHOT = "photo_snapshot"
    VK_IDENTITY = "vk_identity"
    VK_CAPABILITY = "vk_capability"
    VK_UPLOAD_SERVER = "vk_upload_server"
    VK_TEMP_UPLOAD = "vk_temp_upload"
    VK_SAVE = "vk_save"
    VK_WALL = "vk_wall"
    VK_READER_ROLE = "vk_reader_role"
    VK_PROOF = "vk_proof"
    EXPIRY = "expiry"
    RETIRE = "retire"
    SEQUENCE = "sequence"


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
            and (self.frame is None or self.rank is None)
            and (self.frame is None or _safe_num(self.frame, 1, 4))
            and (self.rank is None or _safe_num(self.rank, 0, 2))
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
                and type(signal) is Signal
                and (mode is None or type(mode) is Mode)
                and (reason is None or type(reason) is Reason)
                and (method is None or type(method) is Method)
                and (status is None or _safe_num(status, 100, 599))
                and ((status is not None) == (signal is Signal.HEADERS_RECEIVED))
                and (mode is not Mode.RUNTIME_REAL or self._oci is not None)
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
