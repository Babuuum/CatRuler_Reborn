"""Invocation-local, advisory VK evidence. This module owns no I/O."""

import asyncio
import re
import socket
import ssl
import struct
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from datetime import datetime
from enum import IntEnum, IntFlag
from http import HTTPStatus
from time import monotonic_ns
from uuid import UUID, uuid4

import httpx
from asyncpg.pgproto import pgproto


class Op(IntEnum):
    GRANT = 1
    UPLOAD = 2
    SAVE = 3
    WALL = 4
    VERIFY = 5


class Mark(IntFlag):
    CLIENT = 1 << 0
    BOUND = 1 << 1
    BOUND_OK = 1 << 2
    GATE = 1 << 3
    GATE_OK = 1 << 4
    FACTORY = 1 << 5
    INNER = 1 << 6
    ENCODING_OK = 1 << 7
    BODY_OK = 1 << 8
    CLOSE_OK = 1 << 9
    JSON_OK = 1 << 10
    SHAPE_OK = 1 << 11
    REJECTED = 1 << 12
    QUALIFIED = 1 << 13
    RETRY = 1 << 14
    OK = 1 << 15
    CLOSE_FAILED = 1 << 16
    OWNER_OK = 1 << 17
    POST_OK = 1 << 18
    VISIBLE = 1 << 19
    PHOTOS_OK = 1 << 20
    CAPTION_OK = 1 << 21
    TIMING_OK = 1 << 22
    MATCH = 1 << 23
    CONFIRMED = 1 << 24
    SIZE_DENIED = 1 << 25
    STREAM_FAILED = 1 << 26
    FORM = 1 << 27
    FORM_OK = 1 << 28
    TRANSPORT_CLOSE_FAILED = 1 << 29
    DELEGATE = 1 << 30
    GRANT_ARMED = 1 << 31


class Failure(IntEnum):
    NONE = 0
    OTHER = 1
    CONNECT = 2
    DNS = 3
    TLS = 4
    READ = 5
    WRITE = 6
    PROTOCOL = 7
    POOL = 8
    TIMEOUT = 9
    CANCELLED = 10
    CONNECT_TIMEOUT = 11
    READ_TIMEOUT = 12
    WRITE_TIMEOUT = 13
    POOL_TIMEOUT = 14


class Guard(IntEnum):
    NONE = 0
    STALE_CURRENT = 1
    UPLOAD_CAPABILITY = 2
    NON_MULTIPART = 3
    SCOPE_DENIED = 4


class VKCode(IntEnum):
    NONE = 0
    AUTH = 5
    PERMISSION = 7
    INTERNAL = 10
    CAPTCHA = 14
    ACCESS = 15
    GROUP_AUTH = 27
    RATE_LIMIT = 29
    PARAMETER = 100
    OTHER = 255


_VK_CODES = {code.value: code for code in VKCode if code is not VKCode.NONE}


_FAILURES = (
    (asyncio.CancelledError, Failure.CANCELLED),
    (socket.gaierror, Failure.DNS),
    (ssl.SSLError, Failure.TLS),
    (httpx.ConnectTimeout, Failure.CONNECT_TIMEOUT),
    (httpx.ReadTimeout, Failure.READ_TIMEOUT),
    (httpx.WriteTimeout, Failure.WRITE_TIMEOUT),
    (httpx.PoolTimeout, Failure.POOL_TIMEOUT),
    ((httpx.TimeoutException, TimeoutError), Failure.TIMEOUT),
    (httpx.ConnectError, Failure.CONNECT),
    (httpx.ReadError, Failure.READ),
    (httpx.WriteError, Failure.WRITE),
    (httpx.ProtocolError, Failure.PROTOCOL),
)


class RequestMethod(IntEnum):
    UNOBSERVED = 0
    POST = 1
    OTHER = 2


class UploadHost(IntEnum):
    UNOBSERVED = 0
    VK_COM = 1
    VK_RU = 2
    USERAPI = 3
    VK_CDN = 4
    OTHER = 5


class URLRelation(IntEnum):
    UNOBSERVED = 0
    FIRST = 1
    SAME = 2
    DIFFERENT = 3


class AllowClass(IntEnum):
    UNOBSERVED = 0
    ABSENT = 1
    EMPTY = 2
    POST_LISTED = 3
    POST_NOT_LISTED = 4
    MALFORMED = 5


class MediaClass(IntEnum):
    UNOBSERVED = 0
    ABSENT = 1
    JSON = 2
    HTML = 3
    TEXT = 4
    OTHER = 5
    MALFORMED = 6


class BodyClass(IntEnum):
    UNOBSERVED = 0
    EMPTY = 1
    JSON_LIKE = 2
    HTML_LIKE = 3
    OTHER = 4


@dataclass(frozen=True, slots=True)
class TempDetail:
    method: RequestMethod = RequestMethod.UNOBSERVED
    host: UploadHost = UploadHost.UNOBSERVED
    relation: URLRelation = URLRelation.UNOBSERVED
    allow: AllowClass = AllowClass.UNOBSERVED
    media: MediaClass = MediaClass.UNOBSERVED
    body: BodyClass = BodyClass.UNOBSERVED


@dataclass(frozen=True, slots=True)
class TempV5:
    format: int = 0
    proof: int = 0
    root: int = 0
    mask: int = 0
    photo: int = 0
    server: int = 0
    hash_class: int = 0
    restrictions: int = 0
    decision: int = 0

    def values(self):
        return (
            self.format,
            self.proof,
            self.root,
            self.mask,
            self.photo,
            self.server,
            self.hash_class,
            self.restrictions,
            self.decision,
        )

    def valid(self):
        if not all(
            type(x) in (int,) and 0 <= x <= high
            for x, high in zip(self.values(), (2, 31, 9, 63, 15, 9, 10, 7, 5))
        ):
            return False
        if (
            not self.format
            and self.proof
            or self.proof & 7
            and not self.proof & 16
            or self.proof & 6
            and not self.proof & 1
            or self.root != 1
            and (self.mask or self.photo or self.server or self.hash_class)
        ):
            return False
        if self.root == 1 and any(
            bool(self.mask & bit) != bool(value)
            for bit, value in ((1, self.photo), (2, self.server), (4, self.hash_class))
        ):
            return False
        if self.decision == 1:
            return (
                self.root == 1
                and self.mask & 7 == 7
                and not self.mask & 32
                and self.photo == 1
                and self.server in (1, 2)
                and self.hash_class == 1
            )
        if self.decision == 3:
            return self.root == 0
        if self.decision in (4, 5):
            return (
                self.format in (1, 2)
                and self.proof == 31
                and self.values()[2:]
                == (1, 7 if self.decision == 4 else 23, 2, 1, 1, 0, self.decision)
            )
        return True


@dataclass(frozen=True, slots=True)
class Association:
    attempt: UUID
    owner: UUID
    epoch: int
    ordinal: int
    seq: int
    op: Op


@dataclass(slots=True)
class Evidence:
    association: Association
    started: int = field(default_factory=monotonic_ns)
    verification: int = 0
    known_post: int = 0
    elapsed_ms: int = 0
    marks: Mark = Mark(0)
    status: int = 0
    failure: Failure = Failure.NONE
    guard: Guard = Guard.NONE
    vk_code: VKCode = VKCode.NONE
    temp: TempDetail = field(default_factory=TempDetail)
    temp_v5: TempV5 = field(default_factory=TempV5)


@dataclass(slots=True)
class Collector:
    target: str
    due: datetime
    occurrence: UUID
    run: UUID = field(default_factory=uuid4)
    records: list[Evidence] = field(default_factory=list)
    # Invocation-only capability equality; never serialize or represent URLs.
    _grant_urls: list[httpx.URL] = field(
        default_factory=list, repr=False, compare=False
    )
    _grant_history_complete: bool = field(default=True, repr=False, compare=False)


_run = ContextVar("vk_diagnostic_run", default=None)
_current = ContextVar("vk_diagnostic_operation", default=None)


@contextmanager
def collect(collector):
    token = _run.set(collector)
    try:
        yield
    finally:
        try:
            collector._grant_urls.clear()
            collector._grant_history_complete = False
        except Exception:
            pass
        finally:
            _run.reset(token)


def _diagnostic_owner(value):
    kind = type(value)
    if kind is UUID:
        return value
    if kind is pgproto.UUID:
        octets = value.bytes
        if isinstance(octets, bytes) and len(octets) == 16:
            return UUID(bytes=octets)
    return None


@contextmanager
def operation(lease, op, ordinal=0, seq=1, *, known_post=0):
    current = None
    try:
        collector = _run.get()
        owner = _diagnostic_owner(lease.owner) if collector is not None else None
        if (
            collector is not None
            and len(collector.records) < MAX_RECORDS
            and lease.target == collector.target
            and lease.due == collector.due
            and type(lease.attempt.key) is UUID
            and owner is not None
            and type(lease.epoch) in (int,)
            and 0 < lease.epoch < 2**63
        ):
            current = Evidence(
                Association(lease.attempt.key, owner, lease.epoch, ordinal, seq, op),
                verification=len(collector.records) + 1 if op is Op.VERIFY else 0,
                known_post=(
                    known_post
                    if type(known_post) in (int,) and 0 < known_post < 2**63
                    else 0
                ),
            )
            collector.records.append(current)
    except Exception:
        current = None
    token = _current.set(current)
    try:
        yield current
    except BaseException as exc:
        try:
            failed(exc)
        except Exception:
            pass
        raise
    finally:
        try:
            if current is not None:
                current.elapsed_ms = min(
                    2**32 - 1, (monotonic_ns() - current.started) // 10**6
                )
        except Exception:
            pass
        finally:
            _current.reset(token)


def _optional_observation(fn):
    def observing(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except Exception:
            return None

    return observing


@_optional_observation
def mark(value):
    current = _current.get()
    if current is not None:
        current.marks |= value


@_optional_observation
def headers(status):
    current = _current.get()
    if current is not None and type(status) in (int,) and 100 <= status <= 599:
        current.status = status


@_optional_observation
def failed(exc):
    current = _current.get()
    if current is None or current.failure is not Failure.NONE:
        return
    seen = set()
    fallback = Failure.OTHER
    for _ in range(4):  # The raised exception and at most three cause links.
        if exc is None or id(exc) in seen:
            break
        seen.add(id(exc))
        for kind, value in _FAILURES:
            if isinstance(exc, kind):
                if value in (Failure.DNS, Failure.TLS) or (
                    fallback is Failure.OTHER and value is not Failure.CONNECT
                ):
                    current.failure = value
                    return
                if value is Failure.CONNECT:
                    fallback = value
                break
        exc = exc.__cause__
    current.failure = fallback


@_optional_observation
def denied(guard):
    current = _current.get()
    if current is not None and current.guard is Guard.NONE:
        current.guard = guard


@_optional_observation
def observe_vk_error(code):
    current = _current.get()
    if current is not None and type(code) in (int,) and code > 0:
        current.vk_code = _VK_CODES.get(code, VKCode.OTHER)


def _temp_current():
    current = _current.get()
    return (
        current
        if current is not None and current.association.op in (Op.GRANT, Op.UPLOAD)
        else None
    )


def _host(url):
    host = url.host
    for root, value in (
        ("vk.com", UploadHost.VK_COM),
        ("vk.ru", UploadHost.VK_RU),
        ("userapi.com", UploadHost.USERAPI),
        ("vk-cdn.net", UploadHost.VK_CDN),
    ):
        if host == root or host.endswith("." + root):
            return value
    return UploadHost.OTHER


@_optional_observation
def temp_request(request):
    current = _temp_current()
    if current is not None and current.marks & Mark.INNER:
        method = RequestMethod.POST if request.method == "POST" else RequestMethod.OTHER
        host = (
            _host(request.url)
            if current.association.op is Op.UPLOAD
            else current.temp.host
        )
        current.temp = replace(current.temp, method=method, host=host)


@_optional_observation
def temp_grant_armed(url):
    collector = _run.get()
    if collector is None:
        return
    try:
        current = _temp_current()
        if (
            current is None
            or current.association.op is not Op.GRANT
            or not current.marks & Mark.GRANT_ARMED
            or not current.marks & Mark.INNER
            or current.status != 200
            or type(url) is not httpx.URL
        ):
            collector._grant_history_complete = False
            return
        # Compare transport-armed validated grant URLs only (not proof of
        # poster acceptance or upload success). Retain bounded URL values
        # privately until collect exits; an incomplete history means UNKNOWN.
        seen = collector._grant_urls
        relation = URLRelation.UNOBSERVED
        if len(url.raw_path) > 8192 or len(url.raw_host) > 253 or len(seen) >= 12:
            collector._grant_history_complete = False
        if collector._grant_history_complete:
            relation = (
                URLRelation.FIRST
                if not seen
                else URLRelation.SAME if url in seen else URLRelation.DIFFERENT
            )
            seen.append(url)
        current.temp = replace(current.temp, host=_host(url), relation=relation)
    except Exception:
        collector._grant_history_complete = False


# RFC method tokens are case-sensitive. Never normalize a lowercase `post` to POST.
_TOKEN = re.compile(rb"[!#$%&'*+.^_`|~0-9A-Za-z-]+")


def _header(raw, name):
    if len(raw) > 64:
        return None, False
    matches = []
    for key, value in raw:
        if len(key) <= 64 and key.lower() == name:
            if len(value) > 256 or matches:
                return None, False
            matches.append(value)
    return (matches[0] if matches else None), True


def _allow(raw):
    value, valid = _header(raw, b"allow")
    if not valid:
        return AllowClass.MALFORMED
    if value is None:
        return AllowClass.ABSENT
    if not value.strip(b" \t"):
        return AllowClass.EMPTY
    methods = tuple(part.strip(b" \t") for part in value.split(b","))
    if len(methods) > 16 or not all(_TOKEN.fullmatch(x) for x in methods):
        return AllowClass.MALFORMED
    return AllowClass.POST_LISTED if b"POST" in methods else AllowClass.POST_NOT_LISTED


def _media(raw):
    value, valid = _header(raw, b"content-type")
    if not valid:
        return MediaClass.MALFORMED
    if value is None:
        return MediaClass.ABSENT
    prefix = value.split(b";", 1)[0].strip(b" \t").lower()
    parts = prefix.split(b"/")
    if (
        len(parts) != 2
        or not all(_TOKEN.fullmatch(x) for x in parts)
        or any(x < 32 and x != 9 or x > 126 for x in value)
    ):
        return MediaClass.MALFORMED
    kind, subtype = parts
    if prefix == b"application/json" or subtype.endswith(b"+json"):
        return MediaClass.JSON
    if prefix == b"text/html":
        return MediaClass.HTML
    if prefix == b"text/plain":
        return MediaClass.TEXT
    return MediaClass.OTHER


@_optional_observation
def temp_headers(response):
    current = _temp_current()
    if current is None or not current.marks & Mark.INNER or not current.status:
        return
    raw = response.headers.raw
    current.temp = replace(current.temp, allow=_allow(raw), media=_media(raw))


@_optional_observation
def temp_body(body):
    current = _temp_current()
    if (
        current is None
        or not current.marks & Mark.BODY_OK
        or not current.marks & Mark.INNER
        or not current.status
    ):
        return
    prefix = bytes(body[:64]).lstrip(b" \t\r\n")
    category = (
        BodyClass.EMPTY
        if not body
        else (
            BodyClass.JSON_LIKE
            if prefix.startswith((b"{", b"["))
            else BodyClass.HTML_LIKE if prefix.startswith(b"<") else BodyClass.OTHER
        )
    )
    current.temp = replace(current.temp, body=category)


@_optional_observation
def temp_v5(*values):
    current = _temp_current()
    if current is not None and current.association.op is Op.UPLOAD:
        detail = TempV5(*values)
        if detail.valid():
            current.temp_v5 = detail


def observed(predicate, value):
    if predicate:
        mark(value)
    return predicate


# Fixed-width network byte order. The occurrence is the opaque slot correlation
# ID. V3 adds closed guard and VK error categories to V2.
MAX_RECORDS = 30
_CAPSULE = struct.Struct("!B16s16sqIB")
_RECORD = struct.Struct("!16s16sQBBBIIHBB")
_RECORD_V2 = struct.Struct(_RECORD.format + "Q")
_RECORD_V3 = struct.Struct(_RECORD_V2.format + "BB")
_RECORD_V4 = struct.Struct(_RECORD_V3.format + "6B")
_RECORD_V5 = struct.Struct(_RECORD_V4.format + "9B")
_TEMP_V5_SIZE = _CAPSULE.size + 2 * _RECORD_V5.size
_TEMP_CAPSULE_SIZES = tuple(_CAPSULE.size + n * _RECORD_V4.size for n in (1, 2))
MAX_CAPSULE = _CAPSULE.size + MAX_RECORDS * _RECORD_V3.size


def capsule(collector):
    return _encode(collector, version=3)


def _encode(collector, *, version):
    if not collector.records:
        return None
    seconds, micros = due_key(collector.due)
    packed = [
        _CAPSULE.pack(
            version,
            collector.run.bytes,
            collector.occurrence.bytes,
            seconds,
            micros,
            len(collector.records),
        )
    ]
    for record in collector.records:
        key = record.association
        packed.append(
            ({3: _RECORD_V3, 4: _RECORD_V4, 5: _RECORD_V5}[version]).pack(
                key.attempt.bytes,
                key.owner.bytes,
                key.epoch,
                key.ordinal,
                key.seq,
                key.op,
                record.elapsed_ms,
                record.marks,
                record.status,
                record.failure,
                record.verification,
                record.known_post,
                record.guard,
                record.vk_code,
                *(
                    (
                        record.temp.method,
                        record.temp.host,
                        record.temp.relation,
                        record.temp.allow,
                        record.temp.media,
                        record.temp.body,
                    )
                    if version in (4, 5)
                    else ()
                ),
                *(record.temp_v5.values() if version == 5 else ()),
            )
        )
    return b"".join(packed)


@dataclass(frozen=True, slots=True)
class Record:
    association: Association
    elapsed_ms: int
    marks: Mark
    status: int
    failure: Failure
    verification: int
    known_post: int
    guard: Guard
    vk_code: VKCode
    temp: TempDetail = field(default_factory=TempDetail)
    temp_v5: TempV5 = field(default_factory=TempV5)


def _v5_summary(v):
    if v == TempV5() or not v.valid():
        return {}
    return {
        "temp_v5": {
            "format": ("UNOBSERVED", "JPEG_SDK_BINARY", "PNG_STOCK")[v.format],
            "inner_entered": bool(v.proof & 1),
            "body_complete": bool(v.proof & 2),
            "response_closed": bool(v.proof & 4),
            "owned_transport_closed": bool(v.proof & 8),
            "capability_consumed": bool(v.proof & 16),
            "root": (
                "UNOBSERVED",
                "OBJECT",
                "ARRAY",
                "STRING",
                "NUMBER",
                "BOOL",
                "NULL",
                "DUPLICATE_KEY",
                "MALFORMED",
                "INVALID_CONSTANT",
            )[v.root],
            "required_fields": [
                name
                for bit, name in ((1, "photo"), (2, "server"), (4, "hash"))
                if v.mask & bit
            ],
            "extra_count": ("NONE", "ONE", "TWO_TO_FOUR", "FIVE_OR_MORE")[
                (v.mask >> 3) & 3
            ],
            "error_or_envelope": bool(v.mask & 32),
            "photo": (
                "MISSING",
                "TEXT",
                "BLANK",
                "EMPTY_ARRAY",
                "NULL_LITERAL",
                "INVALID_STRUCTURED_JSON",
                "EMPTY_OBJECT",
                "NULL_ONLY_ARRAY",
                "QUOTED_EMPTY_PAYLOAD",
                "INVALID_UTF8",
                "OVERSIZE",
                "OBJECT",
                "ARRAY",
                "NUMBER",
                "BOOL",
                "NULL",
            )[v.photo],
            "server": (
                "MISSING",
                "POSITIVE_INTEGER",
                "CANONICAL_POSITIVE_STRING",
                "OUT_OF_RANGE",
                "NONCANONICAL_STRING",
                "NUMBER",
                "BOOL",
                "NULL",
                "OBJECT",
                "ARRAY",
            )[v.server],
            "hash": (
                "MISSING",
                "TEXT",
                "BLANK",
                "NULL_LITERAL",
                "INVALID_UTF8",
                "OVERSIZE",
                "OBJECT",
                "ARRAY",
                "NUMBER",
                "BOOL",
                "NULL",
            )[v.hash_class],
            "auth_header": bool(v.restrictions & 1),
            "retry_after": bool(v.restrictions & 2),
            "redirect_header": bool(v.restrictions & 4),
            "decision": (
                "UNASSESSED",
                "VALID",
                "INVALID",
                "STOCK_TRANSIENT",
                "TEMP_BLANK",
                "ALBUM_TEMP_BLANK",
            )[v.decision],
        }
    }


def temp_operator_summary(record):
    """Closed read-only projection of an independently correlated temp record."""
    if type(record) is not Record or record.association.op not in (Op.GRANT, Op.UPLOAD):
        return None
    try:
        reason = HTTPStatus(record.status).name if record.status else "UNOBSERVED"
    except ValueError:
        reason = "OTHER_HTTP_STATUS"
    detail = record.temp
    return {
        "http_status": record.status or None,
        "http_reason": reason,
        "request_method": detail.method.name,
        "upload_host_family": detail.host.name,
        "grant_url_relation": detail.relation.name,
        "allow": detail.allow.name,
        "media_family": detail.media.name,
        "body_shape": detail.body.name,
        "upstream_cause": "NOT_ESTABLISHED",
        **_v5_summary(record.temp_v5),
    }


@dataclass(frozen=True, slots=True)
class Packet:
    run: UUID
    occurrence: UUID
    due: tuple[int, int]
    records: tuple[Record, ...]
    version: int


def due_key(due):
    if due.utcoffset() is None:
        raise ValueError("naive due")
    return int(due.replace(microsecond=0).timestamp()), due.microsecond


_MARK_MASK = sum(Mark)
_READ_MARKS = (
    Mark.OWNER_OK
    | Mark.POST_OK
    | Mark.VISIBLE
    | Mark.PHOTOS_OK
    | Mark.CAPTION_OK
    | Mark.TIMING_OK
    | Mark.MATCH
    | Mark.CONFIRMED
    | Mark.TRANSPORT_CLOSE_FAILED
)
_IMPLICATIONS = (
    (Mark.BOUND_OK, Mark.BOUND),
    (Mark.GATE_OK, Mark.GATE),
    (Mark.FACTORY, Mark.GATE_OK),
    (Mark.FORM_OK, Mark.FORM),
    (Mark.BODY_OK | Mark.STREAM_FAILED | Mark.SIZE_DENIED, Mark.ENCODING_OK),
    (Mark.REJECTED | Mark.SHAPE_OK | Mark.OWNER_OK, Mark.JSON_OK),
    (Mark.OK, Mark.SHAPE_OK),
    (Mark.QUALIFIED, Mark.REJECTED),
    (Mark.POST_OK, Mark.OWNER_OK),
    (Mark.VISIBLE, Mark.POST_OK),
    (Mark.MATCH, Mark.TIMING_OK | Mark.CAPTION_OK | Mark.PHOTOS_OK),
    (Mark.CONFIRMED, Mark.MATCH),
)
_EPOCH_SECONDS = (-62135596800, 253402300799)


def decode_capsule(raw, *, occurrence=None, due=None, invocation=None):
    """Decode one exact capsule. Expected bindings are supplied independently."""
    if type(raw) not in (bytes,) or not _CAPSULE.size <= len(raw) <= MAX_CAPSULE:
        raise ValueError("invalid VK capsule size")
    version, run, slot, seconds, micros, count = _CAPSULE.unpack_from(raw)
    wire = {1: _RECORD, 2: _RECORD_V2, 3: _RECORD_V3, 4: _RECORD_V4, 5: _RECORD_V5}.get(
        version
    )
    run, slot = UUID(bytes=run), UUID(bytes=slot)
    if (
        wire is None
        or not 1 <= count <= MAX_RECORDS
        or (version == 4 and count not in (1, 2))
        or (version == 5 and count != 2)
        or len(raw) != _CAPSULE.size + count * wire.size
        or not run.int
        or not slot.int
        or not _EPOCH_SECONDS[0] <= seconds <= _EPOCH_SECONDS[1]
        or micros >= 1_000_000
        or (occurrence is not None and occurrence != slot)
        or (due is not None and due_key(due) != (seconds, micros))
        or (invocation is not None and invocation != run)
    ):
        raise ValueError("invalid VK capsule header")

    records, keys = [], set()
    scope = None
    for index, fields in enumerate(wire.iter_unpack(raw[_CAPSULE.size :]), 1):
        (
            attempt,
            owner,
            epoch,
            ordinal,
            seq,
            op,
            elapsed,
            bits,
            status,
            failure,
            read,
        ) = fields[:11]
        post = fields[11] if version >= 2 else 0
        guard, vk_code = (
            (Guard(fields[12]), VKCode(fields[13]))
            if version >= 3
            else (Guard.NONE, VKCode.NONE)
        )
        attempt, owner = UUID(bytes=attempt), UUID(bytes=owner)
        op, marks, failure = Op(op), Mark(bits), Failure(failure)
        temp = (
            TempDetail(
                RequestMethod(fields[14]),
                UploadHost(fields[15]),
                URLRelation(fields[16]),
                AllowClass(fields[17]),
                MediaClass(fields[18]),
                BodyClass(fields[19]),
            )
            if version in (4, 5)
            else TempDetail()
        )
        v5 = TempV5(*fields[20:29]) if version == 5 else TempV5()
        key = (op, ordinal, seq)
        independent = op is Op.VERIFY
        if (
            not attempt.int
            or not owner.int
            or not 0 < epoch < 2**63
            or (scope is not None and (attempt, owner, epoch) != scope)
            or key in keys
            or (
                not 1 <= ordinal <= 4
                if op in (Op.GRANT, Op.UPLOAD, Op.SAVE)
                else ordinal != 0
            )
            or not 1 <= seq <= (3 if op in (Op.GRANT, Op.UPLOAD) else 1)
            or bits & ~_MARK_MASK
            or (status and (not 100 <= status <= 599 or not marks & Mark.INNER))
            or (version < 3 and (bits >= 1 << 30 or failure > Failure.CANCELLED))
            or (
                marks & Mark.RETRY
                and (
                    op is not Op.UPLOAD
                    or not (status or version >= 3 and marks & Mark.DELEGATE)
                )
            )
            or (
                marks & (Mark.ENCODING_OK | Mark.CLOSE_OK | Mark.CLOSE_FAILED)
                and not marks & (Mark.INNER | Mark.DELEGATE)
            )
            or (
                marks & Mark.GRANT_ARMED
                and (op is not Op.GRANT or not marks & Mark.DELEGATE)
            )
            or (
                version >= 3 and marks & Mark.SIZE_DENIED and marks & Mark.STREAM_FAILED
            )
            or (
                vk_code and not marks & (Mark.JSON_OK if independent else Mark.REJECTED)
            )
            or (
                version in (4, 5)
                and (
                    op not in (Op.GRANT, Op.UPLOAD)
                    or (temp.method and not marks & Mark.INNER)
                    or (
                        temp.host
                        and (
                            not marks & Mark.INNER
                            or (
                                op is Op.GRANT
                                and (not marks & Mark.GRANT_ARMED or status != 200)
                            )
                        )
                    )
                    or (
                        temp.relation
                        and (
                            op is not Op.GRANT
                            or not temp.host
                            or not marks & Mark.GRANT_ARMED
                        )
                    )
                    or (
                        (temp.allow or temp.media)
                        and (not status or not marks & Mark.INNER)
                    )
                    or (
                        temp.body
                        and (
                            not marks & Mark.BODY_OK
                            or not marks & Mark.INNER
                            or not status
                        )
                    )
                )
            )
            or (
                version == 5
                and (
                    not v5.valid()
                    or op is Op.GRANT
                    and v5 != TempV5()
                    or op is Op.UPLOAD
                    and v5.decision in (4, 5)
                    and not (
                        v5.format in (1, 2)
                        and v5.proof == 31
                        and status == 200
                        and failure is Failure.NONE
                        and guard is Guard.NONE
                        and vk_code is VKCode.NONE
                        and bits == 0x400047FF
                        and temp.method is RequestMethod.POST
                        and temp.allow in (AllowClass.ABSENT, AllowClass.POST_LISTED)
                        and temp.media is MediaClass.JSON
                        and temp.body is BodyClass.JSON_LIKE
                    )
                )
            )
            or read != (index if independent else 0)
            or (independent and version >= 2 and not 0 < post < 2**63)
            or (not independent and (post or marks & _READ_MARKS))
            or any(
                marks & flag and marks & required != required
                for flag, required in _IMPLICATIONS
            )
        ):
            raise ValueError("invalid VK capsule record")
        scope = attempt, owner, epoch
        keys.add(key)
        records.append(
            Record(
                Association(attempt, owner, epoch, ordinal, seq, op),
                elapsed,
                marks,
                status,
                failure,
                read,
                post,
                guard,
                vk_code,
                temp,
                v5,
            )
        )
    if version in (4, 5) and (
        tuple(r.association.op for r in records)
        not in ((Op.GRANT,), (Op.GRANT, Op.UPLOAD))
        or len({(r.association.ordinal, r.association.seq) for r in records}) != 1
        or not any(r.temp != TempDetail() for r in records)
    ):
        raise ValueError("invalid temp diagnostic subset")
    if version == 5:
        if tuple(r.association.op for r in records) != (Op.GRANT, Op.UPLOAD):
            raise ValueError("invalid V5 temporary subset")
        grant, upload = records
        if upload.temp_v5.decision in (4, 5) and not (
            _blank_grant(grant)
            and upload.temp.host == grant.temp.host
            and upload.temp.relation is URLRelation.UNOBSERVED
        ):
            raise ValueError("invalid V5 blank grant")
    return Packet(run, slot, (seconds, micros), tuple(records), version)


def _blank_grant(grant):
    t = grant.temp
    return (
        grant.status == 200
        and int(grant.marks) in (0xD8008FDF, 0xD8008FFF)
        and grant.failure is Failure.NONE
        and grant.guard is Guard.NONE
        and grant.vk_code is VKCode.NONE
        and t.method is RequestMethod.POST
        and t.host
        in (UploadHost.VK_COM, UploadHost.VK_RU, UploadHost.USERAPI, UploadHost.VK_CDN)
        and t.relation in (URLRelation.FIRST, URLRelation.DIFFERENT)
        and t.allow in (AllowClass.ABSENT, AllowClass.POST_LISTED)
        and t.media is MediaClass.JSON
        and t.body is BodyClass.JSON_LIKE
    )


def valid_blank_capsule(raw, lease, ordinal, seq, *, occurrence, invocation):
    try:
        if (
            type(raw) not in (bytes,)
            or len(raw) != _TEMP_V5_SIZE
            or type(occurrence) not in (UUID,)
            or type(invocation) not in (UUID,)
        ):
            return False
        packet = decode_capsule(
            raw, occurrence=occurrence, due=lease.due, invocation=invocation
        )
        owner = _diagnostic_owner(lease.owner)
        return (
            packet.version == 5
            and all(
                r.association
                == Association(lease.attempt.key, owner, lease.epoch, ordinal, seq, op)
                for r, op in zip(packet.records, (Op.GRANT, Op.UPLOAD))
            )
            and packet.records[1].temp_v5.decision in (4, 5)
        )
    except Exception:
        return False


ABSENT_NOT_OBSERVED = "ABSENT_NOT_OBSERVED"


@dataclass(frozen=True, slots=True)
class StockScope:
    """Authorized earliest canonical slot and exact externally read intent.

    Supply a positive known_post only when appointment and successful wall
    receipt agree. A temp intent covers both grant and upload at its sequence.
    """

    occurrence: UUID
    due: datetime
    attempt: UUID
    owner: UUID
    epoch: int
    stage: str
    ordinal: int
    seq: int
    known_post: int = 0


def correlate(packet, stock):
    """Return matching advisory records, or ABSENT_NOT_OBSERVED."""
    if packet is None or (packet.occurrence, packet.due) != (
        stock.occurrence,
        due_key(stock.due),
    ):
        return ABSENT_NOT_OBSERVED
    allowed = {
        "temp": (Op.GRANT, Op.UPLOAD),
        "save": (Op.SAVE,),
        "wall": (Op.WALL, Op.VERIFY),
    }.get(stock.stage, ())
    matches = tuple(
        record
        for record in packet.records
        if record.association.op in allowed
        and record.association
        == Association(
            stock.attempt,
            stock.owner,
            stock.epoch,
            stock.ordinal,
            stock.seq,
            record.association.op,
        )
        and (
            record.association.op is not Op.VERIFY
            or (
                type(stock.known_post) in (int,)
                and 0 < stock.known_post == record.known_post
            )
        )
    )
    return matches or ABSENT_NOT_OBSERVED


def intent_capsule(
    lease, stage, ordinal, seq, *, known_post=0, occurrence=None, invocation=None
):
    """Closed subset; V4 temp only when observed; fall back to V3/NULL."""
    try:
        collector = _run.get()
        if (
            collector is None
            or type(occurrence) not in (UUID,)
            or type(invocation) not in (UUID,)
            or (collector.occurrence, collector.run) != (occurrence, invocation)
            or (collector.target, collector.due)
            != (
                lease.target,
                lease.due,
            )
        ):
            return None
        owner = _diagnostic_owner(lease.owner)
        allowed = {
            "temp": (Op.GRANT, Op.UPLOAD),
            "save": (Op.SAVE,),
            "wall": (Op.WALL,),
            "verify": (Op.VERIFY,),
        }[stage]
        records = [
            r
            for r in collector.records
            if r.association.op in allowed
            and r.association.ordinal == ordinal
            and r.association.seq == seq
        ]
        operations = tuple(r.association.op for r in records)
        expected = (
            ((Op.GRANT,), (Op.GRANT, Op.UPLOAD)) if stage == "temp" else (allowed,)
        )
        if operations not in expected:
            return None
        for record in records:
            if record.association != Association(
                lease.attempt.key,
                owner,
                lease.epoch,
                ordinal,
                seq,
                record.association.op,
            ):
                return None
        if stage == "verify":
            record = records[0]
            if not known_post or record.known_post != known_post:
                return None
            records = [
                replace(
                    record,
                    verification=1,
                    elapsed_ms=min(
                        2**32 - 1, (monotonic_ns() - record.started) // 10**6
                    ),
                )
            ]
        subset = replace(collector, records=records)
        if stage == "temp" and len(records) == 2 and records[-1].temp_v5 != TempV5():
            try:
                raw = _encode(subset, version=5)
                packet = decode_capsule(
                    raw, occurrence=occurrence, due=lease.due, invocation=invocation
                )
                if len(raw) == _TEMP_V5_SIZE and packet.version == 5:
                    return raw
            except Exception:
                pass
            if records[-1].temp_v5.decision in (4, 5):
                return None
        if stage == "temp" and any(r.temp != TempDetail() for r in records):
            try:
                raw = _encode(subset, version=4)
                packet = decode_capsule(
                    raw, occurrence=occurrence, due=lease.due, invocation=invocation
                )
                if len(raw) in _TEMP_CAPSULE_SIZES and packet.version == 4:
                    return raw
            except Exception:
                pass
        raw = capsule(subset)
        if type(raw) not in (bytes,) or len(raw) not in (111, 176):
            return None
        packet = decode_capsule(
            raw,
            occurrence=occurrence,
            due=lease.due,
            invocation=invocation,
        )
        if packet.version != 3:
            return None
        return raw
    except Exception:
        return None


def correlate_intent_capsule(raw, stock, *, invocation, verification=False):
    """Strict external readback. Supply canonical occurrence and exact run ID, never trust payload identity alone."""
    try:
        if (
            type(invocation) not in (UUID,)
            or type(stock) is not StockScope
            or type(raw) not in (bytes,)
            or len(raw) not in (111, 176, *_TEMP_CAPSULE_SIZES, _TEMP_V5_SIZE)
        ):
            return ABSENT_NOT_OBSERVED
        packet = decode_capsule(
            raw, occurrence=stock.occurrence, due=stock.due, invocation=invocation
        )
        if packet.version != 3 and not (
            packet.version in (4, 5) and stock.stage == "temp" and not verification
        ):
            return ABSENT_NOT_OBSERVED
        ops = tuple(record.association.op for record in packet.records)
        expected = (
            ((Op.VERIFY,),)
            if verification and stock.stage == "wall"
            else (
                {
                    "temp": ((Op.GRANT,), (Op.GRANT, Op.UPLOAD)),
                    "save": ((Op.SAVE,),),
                    "wall": ((Op.WALL,),),
                }.get(stock.stage, ())
                if not verification
                else ()
            )
        )
        if ops not in expected:
            return ABSENT_NOT_OBSERVED
        matches = correlate(packet, stock)
        return matches if matches == packet.records else ABSENT_NOT_OBSERVED
    except Exception:
        return ABSENT_NOT_OBSERVED
