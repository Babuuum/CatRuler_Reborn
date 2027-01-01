"""Private, bounded, best-effort provider wire evidence; never dispatch authority."""

import asyncio
import json
import os
import re
import socket
import stat
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from uuid import UUID, uuid4

import httpx

_JOURNAL = "/run/systemd/journal/socket"
_JOURNAL_PARENTS = ("/run", "/run/systemd", "/run/systemd/journal")
_JOURNAL_SUFFIX = b"\nPRIORITY=6\nSYSLOG_IDENTIFIER=catruler-provider-wire\n"
_MAX_PACKET = 8192
_MAX_BODY_COUNT = 16 * 1024 * 1024
_MAX_ELAPSED_MS = 2**31 - 1
_MAX_HEADERS = 64
_MAX_HEADER_VALUE = 1024
_HASH = re.compile(r"[0-9a-f]{64}")
_MEDIA = re.compile(rb"[a-z0-9!#$&^_.+-]+/[a-z0-9!#$&^_.+-]+")
_LENGTH = re.compile(rb"[0-9]{1,9}")


class ScopeStage(StrEnum):
    PRECLAIM = "preclaim"
    RANK_ADMISSION = "rank_admission"
    INFERENCE = "inference"


class Phase(StrEnum):
    CF_BILLING_SUBSCRIPTIONS = "cf_billing_subscriptions"
    CF_CAPTION = "cf_caption"
    CF_IMAGE = "cf_image"
    GIGA_OAUTH = "giga_oauth"
    GIGA_COMPLETION = "giga_completion"
    OR_KEY = "or_key"
    OR_MODEL = "or_model"
    OR_COMPLETION = "or_completion"


class Reason(StrEnum):
    AUTHORITY = "authority"
    DEADLINE = "deadline"
    PRE_WIRE_DENIED = "pre_wire_denied"
    CONNECT_TIMEOUT = "connect_timeout"
    READ_TIMEOUT = "read_timeout"
    WRITE_TIMEOUT = "write_timeout"
    POOL_TIMEOUT = "pool_timeout"
    OPERATION_TIMEOUT = "operation_timeout"
    TRANSPORT_ERROR = "transport_error"
    BODY_READ = "body_read"
    BODY_CAP = "body_cap"
    PARSE = "parse"
    CAPTION_SHAPE = "caption_shape"
    CAPTION_FINISH_LENGTH = "caption_finish_length"
    CAPTION_FINISH_UNCONFIRMED = "caption_finish_unconfirmed"
    CAPTION_CONTENT_MISSING = "caption_content_missing"
    CAPTION_TOO_LONG = "caption_too_long"
    CAPTION_FORMAT = "caption_format"
    CAPTION_ENCODING = "caption_encoding"
    CAPTION_WIRE_CAP = "caption_wire_cap"
    CAPTION_DECODED_CAP = "caption_decoded_cap"
    CAPTION_DECODE = "caption_decode"
    CAPTION_QUOTA_UNCONFIRMED = "caption_quota_unconfirmed"
    CAPTION_RESULT_BINDING = "caption_result_binding"
    RESPONSE_CLOSE = "response_close"
    TRANSPORT_CLOSE = "transport_close"
    CANCELLED = "cancelled"
    UNRESOLVED = "unresolved"


_CAPTION_PARSE_REASONS = frozenset(
    reason for reason in Reason if reason.value.startswith("caption_")
)


def caption_parse_reason(value):
    """Fixed codes only: never copy response data or exception text into telemetry."""
    if _exact(value, str):
        for reason in _CAPTION_PARSE_REASONS:
            if value == reason.value:
                return reason
    return Reason.PARSE


_INCOMPLETE_WIRE_REASONS = frozenset(
    {
        Reason.PRE_WIRE_DENIED,
        Reason.CONNECT_TIMEOUT,
        Reason.READ_TIMEOUT,
        Reason.WRITE_TIMEOUT,
        Reason.POOL_TIMEOUT,
        Reason.OPERATION_TIMEOUT,
        Reason.TRANSPORT_ERROR,
        Reason.BODY_READ,
        Reason.BODY_CAP,
        Reason.RESPONSE_CLOSE,
        Reason.TRANSPORT_CLOSE,
        Reason.CANCELLED,
    }
)


def transport_reason(error):
    """Closed classification only; no exception text, cause or provider data."""
    cls = type(error)
    for exact, reason in (
        (asyncio.CancelledError, Reason.CANCELLED),
        (httpx.ConnectTimeout, Reason.CONNECT_TIMEOUT),
        (httpx.ReadTimeout, Reason.READ_TIMEOUT),
        (httpx.WriteTimeout, Reason.WRITE_TIMEOUT),
        (httpx.PoolTimeout, Reason.POOL_TIMEOUT),
        (TimeoutError, Reason.OPERATION_TIMEOUT),
    ):
        if cls is exact:
            return reason
    return Reason.TRANSPORT_ERROR


class ParserOutcome(StrEnum):
    ACCEPTED = "accepted"
    DENIED = "denied"
    UNKNOWN = "unknown"
    NOT_RUN = "not_run"


class AuthorityOutcome(StrEnum):
    ACCEPTED = "accepted"
    DENIED = "denied"
    UNKNOWN = "unknown"
    NOT_RUN = "not_run"


class Terminal(StrEnum):
    ACCEPTED = "accepted"
    DENIED = "denied"
    UNKNOWN = "unknown"


class Media(StrEnum):
    JSON = "json"
    PNG = "png"
    JPEG = "jpeg"
    WEBP = "webp"
    OTHER = "other"
    MISSING = "missing"
    UNKNOWN = "unknown"


class Encoding(StrEnum):
    IDENTITY = "identity"
    GZIP = "gzip"
    OTHER = "other"
    UNKNOWN = "unknown"


class Framing(StrEnum):
    CONTENT_LENGTH = "content_length"
    CHUNKED = "chunked"
    OTHER = "other"
    UNKNOWN = "unknown"


def _exact(value, expected):
    # Identity rather than isinstance or metaclass equality: reject bool/subtypes.
    return type(value) is expected


def _uuid(value):
    return type(value) is UUID and bool(value.int)


def _small_int(value, low, high):
    return _exact(value, int) and low <= value <= high


@dataclass(frozen=True, slots=True)
class WireScope:
    occurrence: UUID
    due: datetime
    epoch: int
    plan_hash: str | None = None
    invocation: UUID | None = None
    claim_owner: UUID | None = None
    ordinal: int | None = None
    rank: int | None = None
    scope_stage: ScopeStage = ScopeStage.PRECLAIM

    def valid(self):
        if not (
            type(self) is WireScope
            and _uuid(self.occurrence)
            and type(self.due) is datetime
            and self.due.tzinfo is UTC
            and _small_int(self.epoch, 1, 2**31 - 1)
            and (
                self.plan_hash is None
                or (_exact(self.plan_hash, str) and _HASH.fullmatch(self.plan_hash))
            )
            and (self.invocation is None or _uuid(self.invocation))
            and type(self.scope_stage) is ScopeStage
        ):
            return False
        if self.scope_stage is ScopeStage.PRECLAIM:
            return self.claim_owner is self.ordinal is self.rank is None
        if not _uuid(self.claim_owner) or not _small_int(self.ordinal, 0, 4):
            return False
        if self.scope_stage is ScopeStage.RANK_ADMISSION:
            return self.ordinal == 0 and _exact(self.rank, int) and self.rank == 2
        return _small_int(self.rank, 0, 2) if self.ordinal == 0 else self.rank is None

    def for_claim(self, owner, ordinal, rank=None, *, admission=False):
        """Derive only from the same immutable trusted occurrence and owner."""
        try:
            if (
                not self.valid()
                or not _exact(admission, bool)
                or not _uuid(owner)
                or (self.claim_owner is not None and self.claim_owner != owner)
            ):
                return None
            value = WireScope(
                self.occurrence,
                self.due,
                self.epoch,
                self.plan_hash,
                self.invocation,
                owner,
                ordinal,
                rank,
                ScopeStage.RANK_ADMISSION if admission else ScopeStage.INFERENCE,
            )
            return value if value.valid() else None
        except Exception:
            return None

    def _record(self):
        return {
            "occurrence": self.occurrence.hex,
            "due": self.due.isoformat(timespec="microseconds"),
            "epoch": self.epoch,
            "plan_hash": self.plan_hash,
            "invocation": self.invocation.hex if self.invocation is not None else None,
            "claim_owner": (
                self.claim_owner.hex if self.claim_owner is not None else None
            ),
            "ordinal": self.ordinal,
            "rank": self.rank,
            "scope_stage": self.scope_stage.value,
        }


def _phase_scope(scope, phase, client_nonce):
    if (
        type(scope) is not WireScope
        or not scope.valid()
        or type(phase) is not Phase
        or (client_nonce is not None and not _uuid(client_nonce))
        or (client_nonce is not None and phase not in (Phase.OR_KEY, Phase.OR_MODEL))
    ):
        return False
    if phase is Phase.CF_BILLING_SUBSCRIPTIONS:
        return scope.scope_stage is ScopeStage.PRECLAIM
    if phase in (Phase.OR_KEY, Phase.OR_MODEL):
        return (
            scope.scope_stage is ScopeStage.RANK_ADMISSION
            and scope.ordinal == 0
            and scope.rank == 2
        )
    if scope.scope_stage is not ScopeStage.INFERENCE:
        return False
    if phase is Phase.CF_IMAGE:
        return scope.ordinal in (1, 2, 3, 4) and scope.rank is None
    rank = {
        Phase.CF_CAPTION: 0,
        Phase.GIGA_OAUTH: 1,
        Phase.GIGA_COMPLETION: 1,
        Phase.OR_COMPLETION: 2,
    }.get(phase)
    return rank is not None and scope.ordinal == 0 and scope.rank == rank


def _header_classes(response):
    """Only closed classes and bounded integer status, never raw values retained."""
    if type(response) is not httpx.Response:
        return None, Media.UNKNOWN, Encoding.UNKNOWN, Framing.UNKNOWN
    status = response.status_code
    if not _small_int(status, 100, 599):
        status = None
    headers = response.headers
    if type(headers) is not httpx.Headers or len(headers) > _MAX_HEADERS:
        return status, Media.UNKNOWN, Encoding.UNKNOWN, Framing.UNKNOWN
    wanted = {
        b"content-type": [],
        b"content-encoding": [],
        b"content-length": [],
        b"transfer-encoding": [],
    }
    for key, value in headers.raw:
        if not _exact(key, bytes) or len(key) > 64:
            continue
        key = key.lower()
        if key in wanted:
            wanted[key].append(
                value
                if _exact(value, bytes) and len(value) <= _MAX_HEADER_VALUE
                else None
            )
    types = wanted[b"content-type"]
    if not types:
        media = Media.MISSING
    elif len(types) != 1 or types[0] is None:
        media = Media.UNKNOWN
    else:
        token = types[0].split(b";", 1)[0].strip().lower()
        if not _MEDIA.fullmatch(token):
            media = Media.UNKNOWN
        elif token == b"application/json" or (
            token.startswith(b"application/") and token.endswith(b"+json")
        ):
            media = Media.JSON
        else:
            media = {
                b"image/png": Media.PNG,
                b"image/jpeg": Media.JPEG,
                b"image/webp": Media.WEBP,
            }.get(token, Media.OTHER)
    encodings = wanted[b"content-encoding"]
    if not encodings:
        encoding = Encoding.IDENTITY
    elif len(encodings) != 1 or encodings[0] is None:
        encoding = Encoding.UNKNOWN
    else:
        token = encodings[0].strip().lower()
        if not token:
            encoding = Encoding.UNKNOWN
        else:
            encoding = {
                b"identity": Encoding.IDENTITY,
                b"gzip": Encoding.GZIP,
            }.get(token, Encoding.OTHER)
    lengths = wanted[b"content-length"]
    transfers = wanted[b"transfer-encoding"]
    if lengths and transfers:
        framing = Framing.UNKNOWN
    elif lengths:
        if len(lengths) != 1 or lengths[0] is None:
            framing = Framing.UNKNOWN
        else:
            token = lengths[0].strip()
            framing = (
                Framing.CONTENT_LENGTH if _LENGTH.fullmatch(token) else Framing.UNKNOWN
            )
    elif transfers:
        if len(transfers) != 1 or transfers[0] is None:
            framing = Framing.UNKNOWN
        else:
            token = transfers[0].strip().lower()
            framing = (
                Framing.CHUNKED
                if token == b"chunked"
                else Framing.OTHER if token else Framing.UNKNOWN
            )
    else:
        framing = Framing.OTHER
    return status, media, encoding, framing


def _datagram_send(packet, path):
    """Private primitive; production path is fixed in journal_send."""
    if not _exact(packet, bytes) or not 1 <= len(packet) <= _MAX_PACKET:
        return False
    sock = None
    try:
        sock = socket.socket(
            socket.AF_UNIX,
            socket.SOCK_DGRAM | socket.SOCK_NONBLOCK | socket.SOCK_CLOEXEC,
        )
        return sock.sendto(packet, path) == len(packet)
    except Exception:
        # ENOENT, EAGAIN/ENOBUFS, EMSGSIZE, EPERM, and all ordinary failures
        # deliberately drop this evidence; never reconnect or retry.
        return False
    finally:
        if sock is not None:
            try:
                sock.close()
            except Exception:
                pass


def _hex_uuid(value, *, optional=False):
    if optional and value is None:
        return None
    if not _exact(value, str) or not re.fullmatch(r"[0-9a-f]{32}", value):
        raise ValueError("invalid_wire_nonce")
    obj = UUID(hex=value)
    if not _uuid(obj):
        raise ValueError("invalid_wire_nonce")
    return obj


def _packet_valid(packet):
    """Defense at the fixed sink as well as construction: closed canonical schema."""
    if (
        not _exact(packet, bytes)
        or not 1 <= len(packet) <= _MAX_PACKET
        or not packet.startswith(b"MESSAGE={")
        or not packet.endswith(_JOURNAL_SUFFIX)
        or b"\n" in packet[: -len(_JOURNAL_SUFFIX)]
    ):
        return False
    try:
        payload = packet[len(b"MESSAGE=") : -len(_JOURNAL_SUFFIX)]
        row = json.loads(payload)
        if not _exact(row, dict) or set(row) != {
            "v",
            "kind",
            "scope",
            "phase",
            "nonce",
            "client_nonce",
            "entry",
            "milestones",
            "elapsed_ms",
            "http_status",
            "body_bytes",
            "media",
            "encoding",
            "framing",
            "parser",
            "authority",
            "terminal",
            "business_decision",
            "wire_evidence",
            "reason",
        }:
            return False
        if (
            not _exact(row["v"], int)
            or row["v"] != 1
            or row["kind"] != "provider_wire_trace"
        ):
            return False
        raw_scope = row["scope"]
        if not _exact(raw_scope, dict) or set(raw_scope) != {
            "occurrence",
            "due",
            "epoch",
            "plan_hash",
            "invocation",
            "claim_owner",
            "ordinal",
            "rank",
            "scope_stage",
        }:
            return False
        if not _exact(raw_scope["due"], str) or len(raw_scope["due"]) != 32:
            return False
        due = datetime.fromisoformat(raw_scope["due"])
        if due.isoformat(timespec="microseconds") != raw_scope["due"]:
            return False
        scope = WireScope(
            _hex_uuid(raw_scope["occurrence"]),
            due,
            raw_scope["epoch"],
            raw_scope["plan_hash"],
            _hex_uuid(raw_scope["invocation"], optional=True),
            _hex_uuid(raw_scope["claim_owner"], optional=True),
            raw_scope["ordinal"],
            raw_scope["rank"],
            ScopeStage(raw_scope["scope_stage"]),
        )
        phase = Phase(row["phase"])
        nonce = _hex_uuid(row["nonce"])
        client_nonce = _hex_uuid(row["client_nonce"], optional=True)
        if (
            not _phase_scope(scope, phase, client_nonce)
            or nonce
            in (scope.occurrence, scope.invocation, scope.claim_owner, client_nonce)
            or client_nonce is not None
            and client_nonce in (scope.occurrence, scope.invocation, scope.claim_owner)
        ):
            return False
        Media(row["media"])
        Encoding(row["encoding"])
        Framing(row["framing"])
        ParserOutcome(row["parser"])
        AuthorityOutcome(row["authority"])
        terminal = Terminal(row["terminal"])
        business = Terminal(row["business_decision"])
        if row["reason"] is not None:
            reason = Reason(row["reason"])
            if reason in _CAPTION_PARSE_REASONS and (
                phase is not Phase.CF_CAPTION or row["parser"] != "denied"
            ):
                return False
        if not (
            _small_int(row["elapsed_ms"], 0, _MAX_ELAPSED_MS)
            and (row["http_status"] is None or _small_int(row["http_status"], 100, 599))
            and (
                row["body_bytes"] is None
                or _small_int(row["body_bytes"], 0, _MAX_BODY_COUNT)
            )
            and row["entry"] in ("entered", "prewire_denied", "unknown")
            and row["wire_evidence"] in ("complete", "incomplete")
            and _exact(row["milestones"], list)
        ):
            return False
        observed = row["milestones"]
        order = [
            "entered",
            "headers",
            "body_complete",
            "response_closed",
            "transport_closed",
            "terminal",
        ]
        if (
            observed != [item for item in order if item in observed]
            or "terminal" not in observed
        ):
            return False
        if (row["entry"] == "entered") != ("entered" in observed):
            return False
        if (
            ("headers" in observed and "entered" not in observed)
            or (
                ("body_complete" in observed or "response_closed" in observed)
                and "headers" not in observed
            )
            or ("transport_closed" in observed and "entered" not in observed)
            or (row["http_status"] is not None and "headers" not in observed)
            or (row["body_bytes"] is not None and "headers" not in observed)
            or (
                "headers" not in observed
                and (row["media"], row["encoding"], row["framing"])
                != ("unknown", "unknown", "unknown")
            )
        ):
            return False
        if (
            row["entry"] == "prewire_denied"
            and row["reason"] != Reason.PRE_WIRE_DENIED.value
        ):
            return False
        if row["wire_evidence"] == "complete" and (
            (
                row["reason"] is not None
                and Reason(row["reason"]) in _INCOMPLETE_WIRE_REASONS
            )
            or observed != order
            or row["entry"] != "entered"
            or row["http_status"] is None
            or row["body_bytes"] is None
        ):
            return False
        effective = (
            business
            if row["wire_evidence"] == "complete"
            else (
                Terminal.DENIED
                if row["entry"] == "prewire_denied" and business is Terminal.DENIED
                else Terminal.UNKNOWN
            )
        )
        if terminal is not effective:
            return False
        canonical = json.dumps(
            row,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("ascii")
        return canonical == payload
    except Exception:
        return False


def journal_send(packet):
    """Only fixed local journald endpoint; never an authority or fallback sink."""
    try:
        if not _packet_valid(packet):
            return False
        for path in _JOURNAL_PARENTS:
            info = os.lstat(path)
            if (
                not stat.S_ISDIR(info.st_mode)
                or info.st_uid != 0
                or stat.S_IMODE(info.st_mode) & 0o022
            ):
                return False
        info = os.lstat(_JOURNAL)
        if not stat.S_ISSOCK(info.st_mode) or info.st_uid != 0:
            return False
        return _datagram_send(packet, _JOURNAL)
    except Exception:
        return False


class WireTrace:
    """One local nonce for one physical call; no provider IDs or authority."""

    __slots__ = (
        "_scope",
        "_phase",
        "_milestones",
        "_nonce",
        "_client_nonce",
        "_sink",
        "_start",
        "_entered",
        "_header_seen",
        "_body_seen",
        "_response_closed",
        "_transport_closed",
        "_wrapped",
        "_invalid",
        "_body_count",
        "_status",
        "_media",
        "_encoding",
        "_framing",
        "_reason",
        "_prewire_denied",
        "_finished",
        "_attempted",
        "_parser",
        "_authority",
        "_terminal",
        "_elapsed",
    )

    def __init__(self, scope, phase, *, client_nonce=None, sink=None):
        if not _phase_scope(scope, phase, client_nonce) or not callable(sink):
            raise ValueError("invalid_wire_trace_scope")
        self._scope, self._phase = scope, phase
        self._milestones = []
        self._nonce, self._client_nonce = uuid4(), client_nonce
        if (
            not _uuid(self._nonce)
            or self._nonce
            in (scope.occurrence, scope.invocation, scope.claim_owner, client_nonce)
            or (
                client_nonce is not None
                and client_nonce
                in (scope.occurrence, scope.invocation, scope.claim_owner)
            )
        ):
            raise ValueError("invalid_wire_trace_nonce")
        self._sink, self._start = sink, time.monotonic_ns()
        self._entered = self._header_seen = self._body_seen = False
        self._response_closed = self._transport_closed = False
        self._wrapped = self._invalid = self._prewire_denied = False
        self._body_count = None
        self._status = None
        self._media, self._encoding, self._framing = (
            Media.UNKNOWN,
            Encoding.UNKNOWN,
            Framing.UNKNOWN,
        )
        self._reason = None
        self._finished = self._attempted = False
        self._parser = ParserOutcome.NOT_RUN
        self._authority = AuthorityOutcome.NOT_RUN
        self._terminal = Terminal.UNKNOWN
        self._elapsed = None

    @property
    def entered(self):
        return self._entered

    def _active(self):
        if self._finished:
            if not self._attempted:
                self._invalid = True
            return False
        return True

    def enter(self):
        if not self._active():
            return
        if self._entered or self._transport_closed:
            self._invalid = True
            return
        if self._prewire_denied:
            # Contradictory actual entry remains observed; do not retain the
            # earlier no-entry assertion as proof of absence.
            self._invalid = True
            self._prewire_denied = False
            self._reason = Reason.UNRESOLVED
        self._entered = True
        self._milestones.append("entered")

    def headers(self, response):
        if not self._active():
            return
        if (
            not self._entered
            or self._header_seen
            or self._response_closed
            or self._transport_closed
            or type(response) is not httpx.Response
        ):
            self._invalid = True
            return
        try:
            self._status, self._media, self._encoding, self._framing = _header_classes(
                response
            )
            self._header_seen = True
            self._milestones.append("headers")
        except Exception:
            self._invalid = True

    def body_bytes(self, count):
        if not self._active():
            return
        if (
            not self._header_seen
            or self._body_seen
            or self._response_closed
            or self._transport_closed
            or not _small_int(count, 0, _MAX_BODY_COUNT)
        ):
            self._invalid = True
            self._body_count = None
            return
        if self._invalid:
            return
        total = (self._body_count or 0) + count
        if total > _MAX_BODY_COUNT:
            self._invalid = True
            self._body_count = None
            return
        self._body_count = total

    def body_complete(self):
        if not self._active():
            return
        if (
            not self._header_seen
            or self._body_seen
            or self._response_closed
            or self._transport_closed
        ):
            self._invalid = True
            return
        self._body_seen = True
        self._milestones.append("body_complete")
        if self._body_count is None and not self._invalid:
            self._body_count = 0

    def response_closed(self):
        if not self._active():
            return
        if (
            not self._entered
            or not self._header_seen
            or self._response_closed
            or self._transport_closed
        ):
            self._invalid = True
            return
        # Early successful response close is real but incomplete; later body
        # activity is contradictory and must not manufacture a complete trace.
        self._response_closed = True
        self._milestones.append("response_closed")

    def transport_closed(self):
        if not self._active():
            return
        if not self._entered or self._transport_closed:
            self._invalid = True
            return
        if self._header_seen and not self._response_closed:
            self._invalid = True
        self._transport_closed = True
        self._milestones.append("transport_closed")

    def failure(self, kind):
        if not self._active() or type(kind) is not Reason:
            return
        if kind is Reason.PRE_WIRE_DENIED:
            if self._entered:
                self._invalid = True
                kind = Reason.UNRESOLVED
            else:
                self._prewire_denied = True
                self._reason = Reason.PRE_WIRE_DENIED
        if self._reason is None:
            self._reason = kind

    def wrap_response(self, response):
        """Do not consume, close, recreate, or fabricate an already buffered body."""
        try:
            if (
                not self._finished
                and self._header_seen
                and not self._response_closed
                and not self._transport_closed
                and not self._wrapped
                and type(response) is httpx.Response
                and not response.is_stream_consumed
                and not response.is_closed
                and isinstance(response.stream, httpx.AsyncByteStream)
                and type(response.stream) is not _TraceBody
            ):
                response.stream = _TraceBody(response.stream, self)
                self._wrapped = True
        except Exception:
            self._invalid = True
        return response

    def finish(
        self,
        *,
        parser=ParserOutcome.NOT_RUN,
        authority=AuthorityOutcome.NOT_RUN,
        terminal=Terminal.UNKNOWN,
    ):
        if self._finished:
            if not self._attempted:
                self._invalid = True
            return
        self._finished = True
        self._milestones.append("terminal")
        if (
            type(parser) is ParserOutcome
            and type(authority) is AuthorityOutcome
            and type(terminal) is Terminal
        ):
            self._parser, self._authority, self._terminal = parser, authority, terminal
        else:
            self._invalid = True
        try:
            elapsed = (time.monotonic_ns() - self._start) // 1_000_000
            if _small_int(elapsed, 0, _MAX_ELAPSED_MS):
                self._elapsed = elapsed
        except Exception:
            pass

    def _packet(self):
        if not self._finished or self._elapsed is None:
            return None
        complete = (
            not self._invalid
            and self._reason not in _INCOMPLETE_WIRE_REASONS
            and self._milestones
            == [
                "entered",
                "headers",
                "body_complete",
                "response_closed",
                "transport_closed",
                "terminal",
            ]
            and self._entered
            and self._header_seen
            and self._status is not None
            and self._body_seen
            and self._body_count is not None
            and self._response_closed
            and self._transport_closed
        )
        # Actual accepted boundary order, never reconstructed from booleans.
        milestones = list(self._milestones)
        entry = (
            "entered"
            if self._entered
            else (
                "prewire_denied"
                if self._prewire_denied and not self._invalid
                else "unknown"
            )
        )
        effective = (
            self._terminal
            if complete
            else (
                Terminal.DENIED
                if entry == "prewire_denied" and self._terminal is Terminal.DENIED
                else Terminal.UNKNOWN
            )
        )
        record = {
            "v": 1,
            "kind": "provider_wire_trace",
            "scope": self._scope._record(),
            "phase": self._phase.value,
            "nonce": self._nonce.hex,
            "client_nonce": (
                self._client_nonce.hex if self._client_nonce is not None else None
            ),
            "entry": entry,
            "milestones": milestones,
            "elapsed_ms": self._elapsed,
            "http_status": self._status,
            "body_bytes": self._body_count,
            "media": self._media.value,
            "encoding": self._encoding.value,
            "framing": self._framing.value,
            "parser": self._parser.value,
            "authority": self._authority.value,
            "terminal": effective.value,
            "business_decision": self._terminal.value,
            "wire_evidence": "complete" if complete else "incomplete",
            "reason": (
                Reason.UNRESOLVED.value
                if self._invalid
                else (
                    self._reason.value
                    if self._reason is not None
                    else (
                        "unresolved"
                        if not complete and entry != "prewire_denied"
                        else None
                    )
                )
            ),
        }
        packet = (
            b"MESSAGE="
            + json.dumps(
                record,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=True,
                allow_nan=False,
            ).encode("ascii")
            + _JOURNAL_SUFFIX
        )
        return packet if len(packet) <= _MAX_PACKET else None

    def emit_once(self):
        if not self._finished or self._attempted:
            return False
        self._attempted = True
        try:
            packet = self._packet()
            return packet is not None and self._sink(packet) is True
        except Exception:
            return False


def make_trace(scope, phase, *, client_nonce=None, sink=None):
    """Optional evidence: invalid/missing trusted binding never alters the call."""
    try:
        if sink is None:
            return None
        return WireTrace(scope, phase, client_nonce=client_nonce, sink=sink)
    except Exception:
        return None


class _TraceBody(httpx.AsyncByteStream):
    def __init__(self, inner, trace):
        self._inner, self._trace = inner, trace

    async def __aiter__(self):
        try:
            async for chunk in self._inner:
                self._trace.body_bytes(len(chunk) if _exact(chunk, bytes) else None)
                yield chunk
            self._trace.body_complete()
        except asyncio.CancelledError:
            self._trace.failure(Reason.CANCELLED)
            raise
        except Exception:
            self._trace.failure(Reason.BODY_READ)
            raise

    async def aclose(self):
        try:
            await self._inner.aclose()
        except asyncio.CancelledError:
            self._trace.failure(Reason.CANCELLED)
            raise
        except Exception:
            self._trace.failure(Reason.RESPONSE_CLOSE)
            raise
        else:
            self._trace.response_closed()
