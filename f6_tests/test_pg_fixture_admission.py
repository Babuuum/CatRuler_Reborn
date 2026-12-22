"""Defensive test-only recovery controls; no real service or credential access."""

import asyncio
import os
import subprocess
import sys
from contextlib import asynccontextmanager
from time import monotonic

import pytest
from asyncpg import exceptions as pg
from sqlalchemy import exc as sa
from sqlalchemy import text

from f6_tests import test_vk_durable as fixture
from f6_tests.pg_fixture_admission import (
    _ADAPTER_ERROR,
    OwnedProof,
    RecoveryGate,
    _is_08003,
    admit_pair,
)
from f6_tests.test_vk_durable import cluster  # noqa: F401

SENTINEL = "synthetic-only-preserve-no-raw"
PHASES = ("writer_connect", "observer_connect", "writer_identity", "observer_identity")


def wrapped(native=None, *, middle=True):
    inner = native if native is not None else pg.ConnectionDoesNotExistError(SENTINEL)
    root = sa.DBAPIError(None, None, Exception(SENTINEL), hide_parameters=True)
    if middle:
        adapter = _ADAPTER_ERROR(SENTINEL)
        adapter.__cause__ = inner
        root.__cause__ = adapter
    else:
        root.__cause__ = inner
    return root


@pytest.mark.parametrize(
    "native",
    [
        pg.CannotConnectNowError,
        pg.InvalidPasswordError,
        pg.InvalidCatalogNameError,
        pg.TooManyConnectionsError,
        pg.ConnectionFailureError,
        ConnectionRefusedError,
        TimeoutError,
        asyncio.CancelledError,
    ],
)
def test_pin_exact_driver_subtype_and_explicit_cause_only(native):
    assert _is_08003(wrapped())
    assert _is_08003(wrapped(middle=False))
    assert not _is_08003(wrapped(native(SENTINEL)))
    assert not _is_08003(pg.ConnectionDoesNotExistError(SENTINEL))


def test_spoof_context_and_evil_orig_cannot_authorize():
    class MimicError(sa.DBAPIError):
        @property
        def orig(self):
            raise AssertionError(SENTINEL)

        @property
        def __cause__(self):
            raise AssertionError(SENTINEL)

    fake = type("ConnectionDoesNotExistError", (Exception,), {"sqlstate": "08003"})
    assert not _is_08003(wrapped(fake(SENTINEL)))
    obj = MimicError.__new__(MimicError)
    assert not _is_08003(obj)
    comparisons = []

    class Pretend(type):
        def __eq__(cls, value):
            comparisons.append(value)
            return True

    pretend_driver = Pretend(
        "ConnectionDoesNotExistError", (Exception,), {"sqlstate": "08003"}
    )
    pretend_wrapper = Pretend("DBAPIError", (Exception,), {})
    false_wrapper = pretend_wrapper(SENTINEL)
    false_wrapper.__cause__ = pg.ConnectionDoesNotExistError(SENTINEL)
    assert not _is_08003(false_wrapper)
    assert not _is_08003(wrapped(pretend_driver(SENTINEL), middle=False))
    assert not comparisons
    root = wrapped()
    root.__context__, root.__cause__ = root.__cause__, None
    assert not _is_08003(root)
    root.__cause__ = root
    assert not _is_08003(root)


class Rig:
    def __init__(self, fail_phase=None, *, cleanup=None, failure=None, now=10.0):
        self.fail_phase = fail_phase
        self.cleanup = cleanup
        self.failure = failure or wrapped()
        self.now = now
        self.events = []
        self.engines = 0
        self.before = True
        self.after = True

    def operation(self, phase, ident):
        self.events.append((phase, ident))
        if ident < 2 and phase == self.fail_phase:
            raise self.failure

    def make(self, timeout):
        i = self.engines
        self.engines += 1
        self.events.append(("make", i, timeout))
        rig = self

        class Engine:
            @asynccontextmanager
            async def begin(self):
                rig.operation("writer_connect", i)
                try:
                    yield i
                finally:
                    rig.events.append(("closed", i))
                    if rig.cleanup == "close" and i < 2:
                        raise ValueError(SENTINEL)

            @asynccontextmanager
            async def connect(self):
                rig.operation("observer_connect", i)
                try:
                    yield i
                finally:
                    rig.events.append(("closed", i))

            async def dispose(self):
                rig.events.append(("disposed", i))
                if rig.cleanup == "dispose" and i == 0:
                    raise ValueError(SENTINEL)

        return Engine()

    async def verify(self, i):
        self.operation("writer_identity" if i % 2 == 0 else "observer_identity", i)
        return i + 300

    async def proof(self, phase, cutoff):
        self.events.append(("proof", phase, cutoff))
        return getattr(self, phase)

    def gate(self, **kw):
        return RecoveryGate(self.proof, clock=lambda: self.now, **kw)


@pytest.mark.parametrize("phase", PHASES)
def test_all_partial_admission_phases_dispose_before_new_pair(phase):
    async def check():
        rig = Rig(phase)
        gate = rig.gate()
        pair = await admit_pair(rig.make, rig.verify, gate)
        async with pair as writer:
            assert writer == 2
            rig.events.append(("schema", writer))
        await pair.dispose()
        old_proof = rig.events.index(("proof", "before", 16.0))
        assert rig.events.index(("disposed", 0)) < old_proof
        assert rig.events.index(("disposed", 1)) < old_proof
        last_proof = rig.events.index(("proof", "after", 16.0))
        assert old_proof < rig.events.index(("observer_identity", 3)) < last_proof
        assert last_proof < rig.events.index(("schema", 2))
        assert gate.first_stage == phase and gate.outcome == "recovered" and gate.used
        assert SENTINEL not in gate.summary()

    asyncio.run(check())


@pytest.mark.parametrize(
    "cut", ["cancel", "close", "dispose", "proof_before", "proof_after", "none"]
)
def test_error_cleanup_or_missing_proof_cannot_create_an_extra_retry(cut):
    async def check():
        rig = Rig(
            "observer_identity",
            cleanup=cut if cut in ("close", "dispose") else None,
            failure=asyncio.CancelledError(SENTINEL) if cut == "cancel" else None,
        )
        rig.before = cut != "proof_before"
        rig.after = cut != "proof_after"
        gate = rig.gate()
        if cut == "none":
            gate.proof = None
        kind = (
            asyncio.CancelledError
            if cut == "cancel"
            else ValueError if cut in ("close", "dispose") else sa.DBAPIError
        )
        with pytest.raises(kind):
            await admit_pair(rig.make, rig.verify, gate)
        assert rig.engines == (4 if cut == "proof_after" else 2)
        assert ("disposed", 0) in rig.events and ("disposed", 1) in rig.events
        if cut == "proof_after":
            assert ("disposed", 2) in rig.events and ("disposed", 3) in rig.events
        if cut in ("cancel", "close", "dispose", "none"):
            assert not gate.used

    asyncio.run(check())


@pytest.mark.parametrize(
    "boundary", ["equal", "over", "earlier", "capped", "slow_success"]
)
def test_only_recovery_uses_original_monotonic_cutoff(boundary):
    async def check():
        rig = Rig(None if boundary == "slow_success" else "observer_identity")
        e = 15.0 if boundary == "earlier" else None
        gate = rig.gate(earlier_deadline=e)
        original_op = rig.operation

        def operate(phase, ident):
            original_op(phase, ident)
            if boundary == "capped" and phase == "writer_connect" and ident == 2:
                rig.now = 14.75

        rig.operation = operate
        original = rig.verify

        async def verify(i):
            if i == 1:
                rig.now = {
                    "equal": 16,
                    "over": 17,
                    "earlier": 15,
                    "capped": 14.25,
                    "slow_success": 99,
                }[boundary]
            if i == 2 and boundary == "capped":
                rig.now = 15.25
            return await original(i)

        if boundary in ("equal", "over", "earlier"):
            with pytest.raises(sa.DBAPIError):
                await admit_pair(rig.make, verify, gate)
            assert not gate.used
            assert rig.engines == 2
        else:
            pair = await admit_pair(rig.make, verify, gate)
            async with pair:
                pass
            await pair.dispose()
            if boundary == "capped":
                # Both exact fresh caps examined before each respective connect.
                assert ("make", 2, 1.75) in rig.events
                assert ("make", 3, 1.25) in rig.events
                assert ("proof", "after", 16.0) in rig.events
            else:
                assert not gate.used
                assert [e[2] for e in rig.events if e[0] == "make"] == [3, 3]

    asyncio.run(check())


def test_single_token_race_and_schema_fence():
    async def check():
        rig = Rig("observer_connect")
        gate = rig.gate()

        # One token can be consumed even when callbacks race in the same process.
        async def reserve():
            return gate.take("observer_connect", 16)

        assert sorted(
            await asyncio.gather(
                *(asyncio.to_thread(lambda: asyncio.run(reserve())) for _ in range(2))
            )
        ) == [False, True]
        with pytest.raises(sa.DBAPIError):
            await admit_pair(rig.make, rig.verify, gate)
        assert rig.engines == 2
        next_rig = Rig()
        good = next_rig.gate()
        pair = await admit_pair(next_rig.make, next_rig.verify, good)
        with pytest.raises(sa.DBAPIError):
            async with pair:
                raise wrapped()
        await pair.dispose()
        assert next_rig.engines == 2 and not good.used

    asyncio.run(check())


@pytest.mark.parametrize("fault", ["none", "exact_08003"])
def test_genuine_disposable_pg_schema_and_body_once(
    cluster, monkeypatch, fault  # noqa: F811
):  # noqa: F811
    async def check():
        engine_count = 0
        real = fixture.create_async_engine
        actual_seed = fixture.Fixture.seed
        ledger = []
        gate = RecoveryGate(prove)

        def engines(*args, **kw):
            nonlocal engine_count
            ident = engine_count
            engine_count += 1
            owned = real(*args, **kw)

            class Wrapper:
                def __getattr__(self, name):
                    return getattr(owned, name)

                @asynccontextmanager
                async def begin(self):
                    if ident == 0 and fault == "exact_08003":
                        raise wrapped()
                    async with owned.begin() as conn:
                        yield conn

                async def dispose(self):
                    await owned.dispose()
                    ledger.append(("disposed", ident))

            return Wrapper()

        async def seed(f):
            ledger.append(("seed",))
            return await actual_seed(f)

        async def body(f):
            ledger.append(("body",))
            async with f.engine.connect() as a, f.observer.connect() as b:
                a_row = (
                    await a.execute(
                        text("SELECT current_user,session_user,pg_backend_pid()")
                    )
                ).one()
                b_row = (
                    await b.execute(
                        text("SELECT current_user,session_user,pg_backend_pid()")
                    )
                ).one()
                assert (
                    a_row[:2] == b_row[:2] == ("vk_owner", "vk_owner")
                    and a_row[2] != b_row[2]
                )
            assert (
                await f.sql("SELECT count(*) FROM publication_f6.appointment")
            ).scalar_one() == 1

        monkeypatch.setattr(fixture, "create_async_engine", engines)
        monkeypatch.setattr(fixture.Fixture, "seed", seed)
        # Tight scope: this gate has a synthetic proof oracle, not the live controller.
        monkeypatch.setattr(fixture, "RECOVERY", gate)
        monkeypatch.setattr(fixture, "RecoveryGate", lambda: gate)
        await fixture.scenario(cluster, body)
        assert ledger.count(("seed",)) == ledger.count(("body",)) == 1
        assert engine_count == (4 if fault == "exact_08003" else 2)
        assert gate.used == (fault == "exact_08003")
        if fault == "exact_08003":
            assert gate.first_stage == "writer_connect" and gate.outcome == "recovered"

    async def prove(phase, cutoff):
        return phase in ("before", "after") and monotonic() < cutoff

    asyncio.run(check())


@pytest.mark.parametrize("answer", ["fresh", "wrong_nonce", "truncated", "stale"])
def test_fixed_private_pipe_proof(answer):
    async def check():
        request_in, request_out = os.pipe()
        answer_in, answer_out = os.pipe()
        try:
            proof = OwnedProof(
                answer_in,
                request_out,
                os.readlink(f"/proc/self/fd/{answer_in}"),
                os.readlink(f"/proc/self/fd/{request_out}"),
            )

            def actor():
                raw = os.read(request_in, 128)
                nonce = raw.split()[1]
                returned = b"ok " + nonce + b"\n"
                if answer == "wrong_nonce":
                    returned = b"ok " + b"0" * 32 + b"\n"
                if answer == "truncated":
                    returned = returned[:-1]
                os.write(answer_out, returned)

            if answer == "stale":
                assert not await proof("before", monotonic() - 1)
            else:
                task = asyncio.create_task(asyncio.to_thread(actor))
                assert (await proof("before", monotonic() + 2)) == (answer == "fresh")
                await task
        finally:
            for fd in (request_in, request_out, answer_in, answer_out):
                os.close(fd)

    asyncio.run(check())


@pytest.mark.parametrize(
    "fault",
    [
        "none",
        "wrong_cid",
        "wrong_image",
        "restart",
        "oom",
        "exit",
        "wrong_boot",
        "wrong_marker",
    ],
)
def test_controller_rechecks_owned_snapshot_and_pg_identity(fault):
    script = r"""
set -euo pipefail
source offline_tests/f6_pg_owner_proof.sh
cid=$(printf a%.0s {1..64}); image=$(printf b%.0s {1..64})
marker=$(printf c%.0s {1..48})
owned() {
  if [[ "$1" == container ]]; then
    [[ "$3" == "$cid" ]]
    local c=$cid i=$image restart=0 oom=false state=running
    case "$fault" in
      wrong_cid) c=$image;; wrong_image) i=$cid;; restart) restart=1;;
      oom) oom=true;; exit) state=exited;;
    esac
    printf '%s %s %s %s %s 42 10000000000 0 vk-durable\n' "$c" "$i" "$state" "$oom" "$restart"
  else
    [[ "$1" == exec && "$2" == "$cid" && "$3" == psql ]]
    local t="2020-01-01 01:02:03+00" m=$marker
    [[ "$fault" != wrong_boot ]] || t="2020-01-01 01:02:04+00"
    [[ "$fault" != wrong_marker ]] || m=$cid
    printf '%s|160012|vk_owner|vk_owner|vk_test|%s\n' "$t" "$m"
  fi
}
export -f owned
# The timeout child executes the fixed fake driver, not actual podman.
pod=(bash -c 'owned "$@"' unused)
fault=none; export fault cid image marker
anchor=$(f6_owner_snapshot "$cid" "$image")
boot=$(f6_owned_pg_stamp "$cid" "$marker")
fault=$1
f6_serve_owner_proof "$cid" "$image" "$anchor" "$boot" "$marker"
"""
    nonce = "1" * 32
    out = subprocess.run(
        ["bash", "-c", script, "fixture", fault],
        input=f"before {nonce}\nafter {nonce}\n",
        text=True,
        capture_output=True,
        check=True,
        timeout=10,
    )
    assert out.stderr == ""
    assert out.stdout == (f"ok {nonce}\n" * 2 if fault == "none" else "")


def test_real_bash_coproc_pipe_survives_env_exec_into_pytest_process(tmp_path):
    named = tmp_path / "synthetic-fifo"
    os.mkfifo(named)
    script = r"""
set -euo pipefail
source offline_tests/f6_pg_owner_proof.sh
exec 7<>"$2"
coproc F6_PROOF { IFS= read -r line && printf '%s\n' "$line"; }
pid=$F6_PROOF_PID
rx=${F6_PROOF[0]}; tx=${F6_PROOF[1]}
if f6_open_proof_fds 7 "$tx"; then exit 1; fi
exec 7>&-
f6_open_proof_fds "$rx" "$tx"
exec {rx}<&- {tx}>&-
export SYNTHETIC_PROOF_PRIVATE=ignored
env -i HOME=/tmp PATH=/usr/bin:/bin RX="$F6_OWNED_RX_LINK" TX="$F6_OWNED_TX_LINK" "$1" -B - <<'PYTHON'
import fcntl, os, stat
for fd, expected, direction in ((8,os.environ["RX"],os.O_RDONLY),(9,os.environ["TX"],os.O_WRONLY)):
    info = os.fstat(fd)
    assert stat.S_ISFIFO(info.st_mode) and expected == f"pipe:[{info.st_ino}]"
    assert os.readlink(f"/proc/self/fd/{fd}") == expected
    assert fcntl.fcntl(fd,fcntl.F_GETFL)&os.O_ACCMODE==direction
assert "SYNTHETIC_PROOF_PRIVATE" not in os.environ
live=set()
for fd in range(3,128):
    try:
        os.fstat(fd)
    except OSError:
        continue
    live.add(fd)
assert live=={8,9}
os.write(9,b'synthetic\n')
assert os.read(8,64)==b'synthetic\n'
PYTHON
exec 8<&- 9>&-
wait "$pid"
"""
    out = subprocess.run(
        ["bash", "-c", script, "fixture", sys.executable, str(named)],
        text=True,
        capture_output=True,
        check=True,
        timeout=10,
    )
    assert out.stdout == out.stderr == ""
