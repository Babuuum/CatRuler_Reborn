"""Invocation-local, advisory VK evidence. This module owns no I/O."""

import asyncio
import socket
import ssl
import struct
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from datetime import datetime
from enum import IntEnum, IntFlag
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


@dataclass(slots=True)
class Collector:
    target: str
    due: datetime
    occurrence: UUID
    run: UUID = field(default_factory=uuid4)
    records: list[Evidence] = field(default_factory=list)


_run = ContextVar("vk_diagnostic_run", default=None)
_current = ContextVar("vk_diagnostic_operation", default=None)


@contextmanager
def collect(collector):
    token = _run.set(collector)
    try:
        yield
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
MAX_CAPSULE = _CAPSULE.size + MAX_RECORDS * _RECORD_V3.size


def capsule(collector):
    if not collector.records:
        return None
    seconds, micros = due_key(collector.due)
    packed = [
        _CAPSULE.pack(
            3,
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
            _RECORD_V3.pack(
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
    wire = {1: _RECORD, 2: _RECORD_V2, 3: _RECORD_V3}.get(version)
    run, slot = UUID(bytes=run), UUID(bytes=slot)
    if (
        wire is None
        or not 1 <= count <= MAX_RECORDS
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
            if version == 3
            else (Guard.NONE, VKCode.NONE)
        )
        attempt, owner = UUID(bytes=attempt), UUID(bytes=owner)
        op, marks, failure = Op(op), Mark(bits), Failure(failure)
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
                    or not (status or version == 3 and marks & Mark.DELEGATE)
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
                version == 3 and marks & Mark.SIZE_DENIED and marks & Mark.STREAM_FAILED
            )
            or (
                vk_code and not marks & (Mark.JSON_OK if independent else Mark.REJECTED)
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
            )
        )
    return Packet(run, slot, (seconds, micros), tuple(records), version)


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
    """Closed V3 subset, independently revalidated; optional evidence cannot throw."""
    try:
        collector = _run.get()
        if (
            collector is None
            or type(occurrence) is not UUID
            or type(invocation) is not UUID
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
        raw = capsule(replace(collector, records=records))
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
            type(invocation) is not UUID
            or type(stock) is not StockScope
            or type(raw) not in (bytes,)
            or len(raw) not in (111, 176)
        ):
            return ABSENT_NOT_OBSERVED
        packet = decode_capsule(
            raw, occurrence=stock.occurrence, due=stock.due, invocation=invocation
        )
        if packet.version != 3:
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
