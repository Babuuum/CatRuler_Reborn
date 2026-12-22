"""Offline, one admitted tracker per authority and scope. No provider or path discovery.

The trusted owner supplies a non-reentrant factory transferring a fresh directory
FD each time, resolved from its current trusted anchor without following links.
A pinned obsolete directory alone cannot establish the current binding. Filesystem
observations are advisory even after rechecking. Only the memory fixture can install.

Only cooperative fake verifiers are in scope. The event loop requests cancellation
after 30 seconds and cannot forcibly stop arbitrary code.

Proof and retry timestamps use the injected monotonic clock in seconds. A proof must be
issued during the check and answered within 30 seconds. Local confidence lasts
at most 300 seconds. Losing confidence is not evidence of credential expiry.
Transient failures and superseded attempts cool down for 30 seconds from finish.
Denials and invalid proofs suppress repeated checks for this admission. At 1024
distinct candidates fail closed instead of evicting duplicate protection.
"""

import asyncio
import math
import os
import re
import stat
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import Enum, auto
from hashlib import blake2b
from hmac import compare_digest
from threading import Lock
from typing import Protocol

_VERIFY_TIMEOUT_SECONDS = 30


class Active(Enum):
    ABSENT = auto()
    GOOD = auto()
    UNKNOWN = auto()
    EXPIRED = auto()
    DENIED = auto()


class Decision(Enum):
    OPT_IN_REQUIRED = auto()
    ACTIVE_GOOD = auto()
    ACTIVE_UNKNOWN = auto()
    INVALID = auto()
    SUPERSEDED = auto()
    IN_FLIGHT = auto()
    SUPPRESSED = auto()
    UNAVAILABLE = auto()
    DENIED = auto()
    INVALID_PROOF = auto()
    REPORT_ONLY = auto()
    INSTALLED = auto()


class Failure(Enum):
    DENIED = auto()
    UNAVAILABLE = auto()


def _is_exact(value: object, expected: type) -> bool:
    """Reject subclasses (including bool for int) without invoking equality hooks."""
    return type(value) is expected


@dataclass(frozen=True, slots=True, repr=False)
class Scope:
    account: str
    group: int
    channel: str
    profile: str
    role: str = "photo"

    def __post_init__(self):
        for value in (self.account, self.channel, self.profile):
            if not _is_exact(value, str) or not value or value.strip() != value:
                raise ValueError("missing binding")
        if not _is_exact(self.group, int) or self.group <= 0:
            raise ValueError("invalid group")
        if not _is_exact(self.role, str) or self.role != "photo":
            raise ValueError("invalid role")


@dataclass(frozen=True, slots=True, repr=False)
class Directory:
    fresh_fd: Callable[[], int]
    uid: int
    dev: int
    ino: int

    def __post_init__(self):
        if not callable(self.fresh_fd) or any(
            not _is_exact(n, int) or n < 0 for n in (self.uid, self.dev, self.ino)
        ):
            raise ValueError("invalid directory binding")


class _Secret:
    __slots__ = ("__value",)

    def __init__(self, value: bytes):
        self.__value = value

    def matches(self, expected: bytes) -> bool:
        return _is_exact(expected, bytes) and compare_digest(self.__value, expected)

    def _fingerprint(self, key: bytes) -> bytes:
        return blake2b(self.__value, key=key, digest_size=32).digest()

    def _for_scoped_verification(self) -> str:
        return self.__value.decode("ascii")

    def __reduce__(self):
        raise TypeError("private candidate")


@dataclass(frozen=True, slots=True, repr=False, eq=False)
class Probe:
    scope: Scope
    started: float
    _secret: _Secret
    challenge: object = field(default_factory=object, init=False)

    def matches(self, synthetic: bytes) -> bool:
        """For the trusted fake to compare its synthetic fixture."""
        return self._secret.matches(synthetic)


@dataclass(frozen=True, slots=True, repr=False)
class PhotoProof:
    challenge: object
    scope: Scope
    issued: float
    expires: float | None


class Verifier(Protocol):
    async def __call__(self, probe: Probe) -> PhotoProof | Failure: ...


@dataclass(frozen=True, slots=True, repr=False)
class _Snapshot:
    version: tuple
    secret: _Secret


def _parse(raw: bytes, version: tuple) -> _Snapshot | None:
    # Strict offline alphabet, 1..1024 bytes excluding the optional line ending.
    match = re.fullmatch(rb"([A-Za-z0-9_-]{1,1024})(?:\r?\n)?", raw)
    return _Snapshot(version, _Secret(match[1])) if match else None


def _stamp(info: os.stat_result) -> tuple:
    return (
        info.st_dev,
        info.st_ino,
        info.st_ctime_ns,
        info.st_mtime_ns,
        info.st_size,
        info.st_nlink,
        info.st_uid,
        info.st_mode,
    )


def _read(directory: Directory, *, live_vk_token: bool = False) -> _Snapshot | None:
    parent = directory.fresh_fd()
    if not _is_exact(parent, int) or parent < 0:
        return None
    try:
        root = os.fstat(parent)
        if (root.st_uid, root.st_dev, root.st_ino) != (
            directory.uid,
            directory.dev,
            directory.ino,
        ) or root.st_mode != stat.S_IFDIR | 0o700:
            return None
        entry = os.stat("token.txt", dir_fd=parent, follow_symlinks=False)
        if (
            entry.st_uid != directory.uid
            or entry.st_mode != stat.S_IFREG | 0o600
            or entry.st_nlink != 1
            or not 1 <= entry.st_size <= 1026
        ):
            return None
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
        fd = os.open("token.txt", flags, dir_fd=parent)
        try:
            before = _stamp(os.fstat(fd))
            if before != _stamp(entry):
                return None
            raw = os.read(fd, entry.st_size)
            if len(raw) != entry.st_size or os.read(fd, 1):
                return None
            if before != _stamp(os.fstat(fd)):
                return None
            current = os.stat("token.txt", dir_fd=parent, follow_symlinks=False)
            if before != _stamp(current) or _stamp(root) != _stamp(os.fstat(parent)):
                return None
            version = (_stamp(root), before)
            if live_vk_token:
                from app.core.services.posters.vk_auth import TOKEN_PATTERN

                match = re.fullmatch(rb"([A-Za-z0-9._-]{20,1024})(?:\r?\n)?", raw)
                if match is None or not TOKEN_PATTERN.fullmatch(
                    match[1].decode("ascii")
                ):
                    return None
                return _Snapshot(version, _Secret(match[1]))
            return _parse(raw, version)
        finally:
            os.close(fd)
    finally:
        os.close(parent)


def _timestamp(value: object) -> bool:
    return (_is_exact(value, int) and abs(value) < 2**53) or (
        _is_exact(value, float) and math.isfinite(value)
    )


class _Tracker:
    def __init__(
        self,
        scope: Scope,
        verifier: Verifier,
        clock: Callable[[], float],
    ):
        if type(scope) is not Scope or not callable(verifier) or not callable(clock):
            raise ValueError("invalid admission")
        self._scope = scope
        self._verify = verifier
        self._clock = clock
        self._lock = Lock()
        self._key = os.urandom(32)
        self._retry: dict[bytes, float] = {}
        self._running: set[bytes] = set()
        self._generation = 0
        self._state = Active.UNKNOWN
        self._expires = None
        self._confidence = 0
        self._installed: _Secret | None = None

    def _now(self) -> float:
        try:
            now = self._clock()
            return float(now) if _timestamp(now) else math.nan
        except Exception:  # noqa: BLE001 - private clock boundary
            return math.nan

    def observe_active(self, state: Active, *, expires: float | None = None) -> None:
        """Trusted active observation. Unknown expiry cannot establish usability."""
        with self._lock:
            self._generation += 1
            self._state = Active.UNKNOWN
            self._expires = None
            if state is Active.GOOD:
                now = self._now()
                if _timestamp(now) and _timestamp(expires):
                    self._state = Active.GOOD
                    self._expires = expires
                    self._confidence = now + 300
            elif type(state) is Active:
                self._state = state

    def _active(self, now: float) -> Active:
        if self._state is Active.GOOD:
            if now >= self._expires:
                return Active.EXPIRED
            if now >= self._confidence:
                return Active.UNKNOWN
        return self._state

    def status(self) -> Active:
        with self._lock:
            now = self._now()
            return self._active(now) if _timestamp(now) else Active.UNKNOWN

    def _observe(self) -> _Snapshot | None:
        raise NotImplementedError

    def _current(self, snapshot: _Snapshot, key: bytes) -> bool:
        latest = self._observe()
        return (
            latest is not None
            and latest.version == snapshot.version
            and compare_digest(latest.secret._fingerprint(self._key), key)
        )

    def _positive(self, snapshot: _Snapshot, expires: float, until: float) -> Decision:
        return Decision.REPORT_ONLY

    async def check(self, *, initial: bool = False) -> Decision:
        try:
            with self._lock:
                start = self._now()
                if not _timestamp(start):
                    return Decision.ACTIVE_UNKNOWN
                state = self._active(start)
                if state is Active.GOOD:
                    return Decision.ACTIVE_GOOD
                if state is Active.UNKNOWN:
                    return Decision.ACTIVE_UNKNOWN
                if state is Active.ABSENT and initial is not True:
                    return Decision.OPT_IN_REQUIRED
                generation = self._generation
                snapshot = self._observe()
                if snapshot is None:
                    return Decision.INVALID
                key = snapshot.secret._fingerprint(self._key)
                retry = self._retry.get(key, -math.inf)
                if key in self._running:
                    return Decision.IN_FLIGHT
                if start < retry or (
                    key not in self._retry and len(self._retry) >= 1024
                ):
                    return Decision.SUPPRESSED
                if not self._current(snapshot, key):
                    return Decision.SUPERSEDED
                probe = Probe(self._scope, start, snapshot.secret)
                self._running.add(key)
                self._retry[key] = math.inf
        except Exception:  # noqa: BLE001 - never expose factory exceptions
            return Decision.INVALID

        retryable = True
        try:
            try:
                async with asyncio.timeout(_VERIFY_TIMEOUT_SECONDS) as deadline:
                    result = await self._verify(probe)
                if deadline.expired():  # The fake may have caught cancellation.
                    result = Failure.UNAVAILABLE
            except Exception:  # noqa: BLE001 - discard transport details
                result = Failure.UNAVAILABLE
            with self._lock:
                if generation != self._generation or not self._current(snapshot, key):
                    return Decision.SUPERSEDED
                now = self._now()
                if not _timestamp(now) or not 0 <= now - start < 30:
                    return Decision.UNAVAILABLE
                if result is Failure.UNAVAILABLE:
                    return Decision.UNAVAILABLE
                retryable = False
                if result is Failure.DENIED:
                    return Decision.DENIED
                if (
                    type(result) is not PhotoProof
                    or result.challenge is not probe.challenge
                    or type(result.scope) is not Scope
                    or result.scope != self._scope
                    or not _timestamp(result.issued)
                    or not start <= result.issued <= now
                    or result.expires is not None
                    and (not _timestamp(result.expires) or result.expires <= now)
                ):
                    return Decision.INVALID_PROOF
                until = result.issued + 300
                if result.expires is None:
                    self._retry[key] = until
                    return Decision.REPORT_ONLY
                until = min(until, result.expires)
                self._retry[key] = until
                return self._positive(snapshot, result.expires, until)
        except asyncio.CancelledError:
            pass  # Re-raise outside the handler to discard the original context.
        except Exception:  # noqa: BLE001 - fresh FD factory may raise
            return Decision.SUPERSEDED
        finally:
            with self._lock:
                self._running.remove(key)
                if retryable:
                    end = self._now()
                    if _timestamp(end):
                        self._retry[key] = max(start, end) + 30
        raise asyncio.CancelledError()


class FileTracker(_Tracker):
    def __init__(
        self,
        directory: Directory,
        scope: Scope,
        verifier: Verifier,
        clock: Callable[[], float] = time.monotonic,
    ):
        if type(directory) is not Directory:
            raise ValueError("missing directory")
        super().__init__(scope, verifier, clock)
        self._directory = directory

    def _observe(self) -> _Snapshot | None:
        return _read(self._directory)


class MemoryFixture(_Tracker):
    """The entire writer and active store live under this instance's lock."""

    def __init__(
        self,
        scope: Scope,
        verifier: Verifier,
        clock: Callable[[], float] = time.monotonic,
    ):
        super().__init__(scope, verifier, clock)
        self._revision = 0
        self._candidate = None

    def write(self, synthetic: bytes) -> None:
        with self._lock:
            self._revision += 1
            self._candidate = (
                _parse(synthetic, (self._revision,))
                if _is_exact(synthetic, bytes) and len(synthetic) <= 1026
                else None
            )

    def _observe(self) -> _Snapshot | None:
        return self._candidate

    def _positive(self, snapshot: _Snapshot, expires: float, until: float) -> Decision:
        self._installed = snapshot.secret
        self._generation += 1
        self._state = Active.GOOD
        self._expires = expires
        self._confidence = until
        return Decision.INSTALLED
