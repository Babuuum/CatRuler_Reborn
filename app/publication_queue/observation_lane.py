"""Provider branch optional telemetry sidecar; no domain decisions or calls."""

import asyncio
import json
import re
import time
from dataclasses import dataclass
from uuid import UUID, uuid4

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.core.services.generation.observation import (
    Channel,
    Method,
    Mode,
    Model,
    Reason,
    Route,
    Signal,
    Stage,
    StorageScope,
    valid_vk_observation_labels,
)

_RELEASE = re.compile(r"[0-9a-f]{40}")
_OCI = re.compile(r"sha256:[0-9a-f]{64}")
_HEX = re.compile(r"[0-9a-f]{32}")
_I = int
_S = str
_D = dict
_MAX_SEQ = 9007199254740991
_MAX_LOSS = 2147483647
_RESULTS = frozenset(
    {"accepted", "duplicate", "stale", "capacity", "conflict", "denied", "invalid"}
)
_FIELDS = frozenset(
    {
        "v",
        "seq",
        "session",
        "release_sha",
        "installed_oci",
        "utc_epoch_ms",
        "elapsed_ms_same_process",
        "operation",
        "occurrence",
        "epoch",
        "attempt",
        "frame",
        "rank",
        "route",
        "model",
        "stage",
        "signal",
        "mode",
        "reason",
        "method",
        "http_status",
    }
)
_INSERT = text(
    """
SELECT provider_observation.offer(
 :scope,:epoch,:session,:seq,:utc,:elapsed,:operation,:occurrence,:attempt,
 CAST(:frame AS smallint),CAST(:rank AS smallint),:route,:model,:stage,:signal,:mode,:reason,
 :method,CAST(:status AS smallint),:gap,:release,:oci
)
"""
)


def _number(value, low, high):
    return type(value) is _I and low <= value <= high


def _identifier(value):
    if type(value) is not _S or _HEX.fullmatch(value) is None:
        raise ValueError
    parsed = UUID(hex=value)
    if not parsed.int:
        raise ValueError
    return parsed


def _nullable(value, convert):
    return None if value is None else convert(value)


def _enum(value, kind):
    if type(value) is not _S:
        raise ValueError
    return kind(value)


def _unique_pairs(pairs):
    output = dict(pairs)
    if len(output) != len(pairs):
        raise ValueError
    return output


@dataclass(frozen=True, slots=True)
class Binding:
    """Trusted telemetry deployment binding; not a domain eligibility proof."""

    scope: UUID
    epoch: int
    release: str
    oci: str | None = None

    def valid(self):
        return (
            type(self.scope) is UUID
            and bool(self.scope.int)
            and _number(self.epoch, 1, 2**31 - 1)
            and type(self.release) is _S
            and _RELEASE.fullmatch(self.release) is not None
            and (
                self.oci is None
                or (type(self.oci) is _S and _OCI.fullmatch(self.oci) is not None)
            )
        )


@dataclass(frozen=True, slots=True)
class _Record:
    source: StorageScope
    release: str
    oci: str | None
    session: UUID
    seq: int
    utc: int
    elapsed: int | None
    operation: UUID | None
    occurrence: UUID | None
    attempt: UUID | None
    frame: int | None
    rank: int | None
    route: Route
    model: Model | None
    stage: Stage
    signal: Signal | str
    mode: Mode | None
    reason: Reason | None
    method: Method | None
    status: int | None
    gap: int | None = None

    def params(self):
        # Only typed fields; no original encoded payload is sent to SQL.
        return dict(
            scope=self.source.target,
            epoch=self.source.epoch,
            session=self.session,
            seq=self.seq,
            utc=self.utc,
            elapsed=self.elapsed,
            operation=self.operation,
            occurrence=self.occurrence,
            attempt=self.attempt,
            frame=self.frame,
            rank=self.rank,
            route=self.route,
            model=self.model,
            stage=self.stage,
            signal=self.signal,
            mode=self.mode,
            reason=self.reason,
            method=self.method,
            status=self.status,
            gap=self.gap,
            release=self.release,
            oci=self.oci,
        )


def _decode(raw, source, binding):
    try:
        if not _matches(source, binding) or type(raw) is not _S or len(raw) > 2048:
            return None
        row = json.loads(raw, object_pairs_hook=_unique_pairs)
        if (
            type(row) is not _D
            or row.keys() != _FIELDS
            or not _number(row["v"], 1, 1)
            or not _number(row["epoch"], 1, 2**31 - 1)
            or row["epoch"] != binding.epoch
            or row["release_sha"] != binding.release
            or row["installed_oci"] != binding.oci
            or not _number(row["seq"], 1, _MAX_SEQ)
            or not _number(row["utc_epoch_ms"], 946684800000, 4102444799999)
        ):
            return None
        elapsed, frame, rank, status = (
            row[field]
            for field in ("elapsed_ms_same_process", "frame", "rank", "http_status")
        )
        for value, lower, upper in (
            (elapsed, 0, _MAX_SEQ),
            (frame, 0, 3),
            (rank, 0, 2),
            (status, 100, 599),
        ):
            if value is not None and not _number(value, lower, upper):
                return None
        if (frame is None) != (rank is None):
            return None
        signal = _enum(row["signal"], Signal)
        method = _nullable(row["method"], lambda value: _enum(value, Method))
        mode = _nullable(row["mode"], lambda value: _enum(value, Mode))
        if (signal is Signal.HEADERS_RECEIVED) != (status is not None):
            return None
        if signal in (Signal.HEADERS_RECEIVED, Signal.HANDLER_ENTERED) and (
            method is None or mode is Mode.PRE_WIRE_DENIED
        ):
            return None
        if mode is Mode.RUNTIME_REAL and binding.oci is None:
            return None
        route = _enum(row["route"], Route)
        model = _nullable(row["model"], lambda value: _enum(value, Model))
        stage = _enum(row["stage"], Stage)
        if not valid_vk_observation_labels(route, model, stage):
            return None
        return _Record(
            source,
            binding.release,
            binding.oci,
            _identifier(row["session"]),
            row["seq"],
            row["utc_epoch_ms"],
            elapsed,
            _identifier(row["operation"]),
            _nullable(row["occurrence"], _identifier),
            _nullable(row["attempt"], _identifier),
            frame,
            rank,
            route,
            model,
            stage,
            signal,
            mode,
            _nullable(row["reason"], lambda value: _enum(value, Reason)),
            method,
            status,
        )
    except (ValueError, KeyError, TypeError, RecursionError):
        return None


def _matches(source, binding):
    return (
        type(source) is StorageScope
        and source.valid()
        and source.target == binding.scope
        and source.epoch == binding.epoch
    )


class Store:
    """Separate, bounded telemetry connection only; never inject the domain pool."""

    def __init__(self, engine: AsyncEngine, binding: Binding):
        if (
            type(engine) is not AsyncEngine
            or engine.echo
            or not engine.sync_engine.hide_parameters
            or type(binding) is not Binding
            or not binding.valid()
        ):
            raise ValueError("invalid_observation_store")
        self._engine, self.binding = engine, binding

    @classmethod
    def open(cls, protected_database_url, binding):
        """Owned sidecar pool for an independently preflighted scoped writer role."""
        engine = create_async_engine(
            protected_database_url,
            echo=False,
            hide_parameters=True,
            pool_size=1,
            max_overflow=0,
            pool_timeout=0.25,
        )
        return cls(engine, binding)

    async def close(self):
        await self._engine.dispose()

    async def _append(self, records):
        if type(records) is not tuple or not 1 <= len(records) <= 32:
            raise ValueError("invalid_observation_batch")
        if any(
            type(entry) is not _Record
            or not _matches(entry.source, self.binding)
            or (entry.release, entry.oci) != (self.binding.release, self.binding.oci)
            for entry in records
        ):
            return ("denied",) * len(records)
        async with self._engine.begin() as conn:
            await conn.execute(text("SET LOCAL statement_timeout='300ms'"))
            await conn.execute(text("SET LOCAL lock_timeout='100ms'"))
            outcomes = []
            for entry in records:
                result = await conn.execute(_INSERT, entry.params())
                code = result.scalar_one()
                if type(code) is not _S or code not in _RESULTS:
                    raise RuntimeError("observation_result_unrecognized")
                outcomes.append(code)
        # Accepted only after SQLAlchemy returned from the transaction commit.
        return tuple(outcomes)


class Lane:
    """One explicit flusher; no background tasks, sockets or awaits at capture.

    The domain writes only to Channel. A separate owner calls capture/flush_once
    using this sidecar lane; it is never registered in a production runtime.
    """

    def __init__(self, store, binding, *, capacity=128, batch=16, clock=time.monotonic):
        if (
            type(binding) is not Binding
            or not binding.valid()
            or not _number(capacity, 1, 256)
            or not _number(batch, 1, 32)
        ):
            raise ValueError("invalid_observation_lane")
        self._binding, self._store, self._batch_size, self._clock = (
            binding,
            store,
            batch,
            clock,
        )
        self._queue = asyncio.Queue(maxsize=capacity)
        self._pending, self._retries = (), 0
        self._busy, self._next = False, 0.0
        self._unseen, self._gap_session, self._gap_seq = 0, uuid4(), 0

    def _note_loss(self, count):
        self._unseen = min(self._unseen + count, _MAX_LOSS)

    def capture(self, channel):
        if (
            type(channel) is not Channel
            or not _matches(channel.storage_scope, self._binding)
            or channel.storage_fingerprint != (self._binding.release, self._binding.oci)
        ):
            return 0
        source = channel.storage_scope
        records, gaps = channel.drain()
        self._note_loss(gaps)
        admitted = 0
        for raw in records:
            entry = _decode(raw, source, self._binding)
            if entry is None:
                self._note_loss(1)
                continue
            try:
                self._queue.put_nowait(entry)
                admitted += 1
            except asyncio.QueueFull:
                self._note_loss(1)
        return admitted

    def _pick(self):
        picked = []
        while len(picked) < self._batch_size:
            try:
                picked.append(self._queue.get_nowait())
            except asyncio.QueueEmpty:
                break
        if len(picked) < self._batch_size and self._unseen and self._gap_seq < _MAX_SEQ:
            stamp = time.time_ns() // 1_000_000
            if _number(stamp, 946684800000, 4102444799999):
                self._gap_seq += 1
                picked.append(
                    _Record(
                        StorageScope(self._binding.scope, self._binding.epoch),
                        self._binding.release,
                        self._binding.oci,
                        self._gap_session,
                        self._gap_seq,
                        stamp,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        Route.QUEUE,
                        None,
                        Stage.OPERATION,
                        "gap",
                        None,
                        Reason.UNRESOLVED,
                        None,
                        None,
                        self._unseen,
                    )
                )
                self._unseen = 0
        return tuple(picked)

    def _remove(self, outcomes=None):
        for index, entry in enumerate(self._pending):
            if outcomes is None or outcomes[index] not in ("accepted", "duplicate"):
                self._note_loss(entry.gap or 1)
            if entry.gap is None:
                self._queue.task_done()
        self._pending, self._retries = (), 0

    async def flush_once(self):
        """At most one bounded connection attempt; same IDs on telemetry retry."""
        now = self._clock()
        if self._busy or now < self._next:
            return "idle"
        if not self._pending:
            self._pending = self._pick()
        if not self._pending:
            return "idle"
        if type(self._store) is not Store or self._store.binding != self._binding:
            self._remove()
            self._next = now + 0.25
            return "sink_unavailable"
        self._busy, self._next = True, now + 0.25
        self._retries += 1
        try:
            async with asyncio.timeout(1):
                codes = await self._store._append(self._pending)
            if len(codes) != len(self._pending):
                raise RuntimeError("observation_result_unrecognized")
            self._remove(codes)
            return "observations_flushed"
        except asyncio.CancelledError:
            if self._retries >= 2:
                self._remove()
            raise
        except Exception:
            if self._retries >= 2:
                self._remove()
            return "observation_unknown"
        finally:
            self._busy = False

    def pending_summary(self):
        """Loss is observability only and never proves that a request did not occur."""
        return self._queue.qsize(), len(self._pending), self._unseen
