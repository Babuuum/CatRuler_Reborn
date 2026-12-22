"""One bounded pre-schema recovery for the owned, disposable PG fixture."""

import asyncio
import fcntl
import os
import re
import secrets
import select
import stat
from contextlib import AsyncExitStack
from threading import Lock
from time import monotonic

from asyncpg.exceptions import ConnectionDoesNotExistError
from sqlalchemy.dialects.postgresql.asyncpg import AsyncAdapt_asyncpg_dbapi
from sqlalchemy.exc import DBAPIError

_CONNECT_CAP = 3
_WINDOW = 2 * _CONNECT_CAP
_CAUSE = BaseException.__cause__
_ADAPTER_ERROR = AsyncAdapt_asyncpg_dbapi.Error


def _is_08003(error):
    # No name/state/message matching and no orig accessor. SQLAlchemy's
    # standard explicit cause must expose the actual pinned driver class.
    wrapper_type = type(error)
    if wrapper_type is not DBAPIError:
        return False
    cause = _CAUSE.__get__(error, wrapper_type)
    cause_type = type(cause)
    if cause_type is _ADAPTER_ERROR:
        cause = _CAUSE.__get__(cause, cause_type)
    native_type = type(cause)
    return (
        native_type is ConnectionDoesNotExistError
        and vars(ConnectionDoesNotExistError).get("sqlstate") == "08003"
    )


class OwnedProof:
    """One bounded channel to the separate, fixed owner controller."""

    def __init__(self, read_fd, write_fd, read_link, write_link):
        self.read_fd = read_fd
        self.write_fd = write_fd
        self.read_link = read_link
        self.write_link = write_link
        self.pid = os.getpid()
        if not self._owned():
            raise ValueError("unavailable owned fixture proof")

    def _owned(self):
        if (
            self.pid != os.getpid()
            or self.read_fd == self.write_fd
            or self.read_link == self.write_link
        ):
            return False
        for fd, expected, direction in (
            (self.read_fd, self.read_link, os.O_RDONLY),
            (self.write_fd, self.write_link, os.O_WRONLY),
        ):
            if not (3 <= fd <= 63 and expected):
                return False
            token = re.fullmatch(r"pipe:\[([1-9][0-9]{0,19})\]", expected)
            info = os.fstat(fd)
            if (
                not token
                or not stat.S_ISFIFO(info.st_mode)
                or info.st_ino != int(token[1])
                or os.readlink(f"/proc/self/fd/{fd}") != expected
                or fcntl.fcntl(fd, fcntl.F_GETFL) & os.O_ACCMODE != direction
            ):
                return False
        return True

    def _ask(self, phase, cutoff):
        if self.pid != os.getpid() or phase not in ("before", "after"):
            return False
        nonce = secrets.token_hex(16).encode("ascii")
        send = phase.encode("ascii") + b" " + nonce + b"\n"
        try:
            if not self._owned():
                return False
            if not select.select([], [self.write_fd], [], max(0, cutoff - monotonic()))[
                1
            ]:
                return False
            if monotonic() >= cutoff or os.write(self.write_fd, send) != len(send):
                return False
            if not select.select([self.read_fd], [], [], max(0, cutoff - monotonic()))[
                0
            ]:
                return False
            reply = os.read(self.read_fd, 64)
            return (
                monotonic() < cutoff
                and self._owned()
                and reply == b"ok " + nonce + b"\n"
            )
        except (OSError, ValueError):
            return False

    async def __call__(self, phase, cutoff):
        return await asyncio.to_thread(self._ask, phase, cutoff)


class RecoveryGate:
    def __init__(self, proof=None, *, earlier_deadline=None, clock=monotonic):
        self.proof = proof
        self.earlier_deadline = earlier_deadline
        self.clock = clock
        self.pid = os.getpid()
        self.first_stage = None
        self._lock = Lock()
        self.outcome = "clean"
        self.used = False

    @classmethod
    def from_harness(cls):
        try:
            read_fd = os.environ.get("F6_PG_PROOF_IN")
            write_fd = os.environ.get("F6_PG_PROOF_OUT")
            if read_fd == "8" and write_fd == "9":
                return cls(
                    OwnedProof(
                        8,
                        9,
                        os.environ.get("F6_PG_PROOF_IN_LINK"),
                        os.environ.get("F6_PG_PROOF_OUT_LINK"),
                    )
                )
        except (ValueError, OSError):
            pass
        return cls()

    def _record_first(self, stage):
        if self.first_stage is None:
            self.first_stage = stage
            self.outcome = "denied"

    def note(self, stage):
        if self.pid == os.getpid():
            with self._lock:
                self._record_first(stage)

    def take(self, stage, cutoff):
        # A fork cannot inherit recovery authority or wait on a parent lock.
        if self.pid != os.getpid():
            return False
        with self._lock:
            self._record_first(stage)
            if (
                self.used
                or self.proof is None
                or self.clock() >= cutoff
                or asyncio.current_task().cancelling()
            ):
                return False
            self.used = True
            self.outcome = "attempted"
            return True

    def summary(self):
        if self.first_stage is None:
            return f"F6_PG_RECOVERY gate={'available' if self.proof else 'disabled'} used=0 outcome=clean"
        return (
            f"F6_PG_RECOVERY gate={'available' if self.proof else 'disabled'} "
            f"used={int(self.used)} first=08003 phase={self.first_stage} outcome={self.outcome}"
        )


RECOVERY = RecoveryGate.from_harness()


class Pair:
    def __init__(self):
        self.stack = AsyncExitStack()
        self.engine = self.observer = self.writer = None
        self.phase = "writer_connect"

    async def open(self, make_engine, verify, cap, *, recovering=False):
        self.engine = make_engine(cap())
        if not recovering:
            self.observer = make_engine(cap())
        self.writer = await self.stack.enter_async_context(self.engine.begin())
        self.phase = "observer_connect"
        if recovering:
            self.observer = make_engine(cap())
        second = await self.stack.enter_async_context(self.observer.connect())
        self.phase = "writer_identity"
        pid = await verify(self.writer)
        self.phase = "observer_identity"
        if pid == await verify(second):
            raise RuntimeError("fixture requires independent PostgreSQL sessions")

    async def __aenter__(self):
        return self.writer

    async def __aexit__(self, kind, value, trace):
        return await self.stack.__aexit__(kind, value, trace)

    async def dispose(self):
        try:
            if self.engine is not None:
                await self.engine.dispose()
        finally:
            if self.observer is not None:
                await self.observer.dispose()

    async def unwind(self, kind, value, trace):
        try:
            await self.stack.__aexit__(kind, value, trace)
        finally:
            await self.dispose()


async def admit_pair(make_engine, verify, gate):
    """Return one open ready pair; no callback with fixture effects is accepted."""
    started = gate.clock()
    first = Pair()
    try:
        # Keep the original successful path and both individual 3s caps.
        await first.open(make_engine, verify, lambda: _CONNECT_CAP)
        return first
    except BaseException as error:
        eligible = _is_08003(error)
        if eligible:
            gate.note(first.phase)
        # Exact native exception and traceback drive rollback/partial unwind.
        # Cleanup failure/cancellation cannot reach recovery admission.
        await first.unwind(
            type(error), error, BaseException.__traceback__.__get__(error)
        )
        if not eligible:
            raise

        cutoff = started + _WINDOW
        if gate.earlier_deadline is not None:
            cutoff = min(cutoff, gate.earlier_deadline)
        if not gate.take(first.phase, cutoff):
            raise

        def cap():
            remaining = cutoff - gate.clock()
            if remaining <= 0 or asyncio.current_task().cancelling():
                raise TimeoutError("fixture recovery boundary closed")
            return min(_CONNECT_CAP, remaining)

        fresh = Pair()
        try:
            # One deadline only for recovery. No timeout or retry is carried
            # into schema, test body or ordinary fixture cleanup.
            async with asyncio.timeout_at(
                asyncio.get_running_loop().time() + cap_envelope(gate, cutoff)
            ):
                if not await gate.proof("before", cutoff):
                    gate.outcome = "denied"
                    raise
                cap()
                await fresh.open(make_engine, verify, cap, recovering=True)
                if not await gate.proof("after", cutoff):
                    gate.outcome = "denied"
                    raise
                cap()
            gate.outcome = "recovered"
            return fresh
        except BaseException as failure:
            if gate.outcome != "denied":
                gate.outcome = "failed"
            await fresh.unwind(
                type(failure), failure, BaseException.__traceback__.__get__(failure)
            )
            raise


def cap_envelope(gate, cutoff):
    remaining = cutoff - gate.clock()
    if remaining <= 0 or asyncio.current_task().cancelling():
        raise TimeoutError("fixture recovery boundary closed")
    return remaining
