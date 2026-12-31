"""S4: supervisor authority and preconsumed billing probes, entirely synthetic."""

import asyncio
import os
import socket
import struct
import threading
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.publication_queue import stock_authority as authority
from app.publication_queue.domain import digest
from app.publication_queue.prep_worker import PrepBlockedError, check
from app.publication_queue.stock_ticket import StockTicket
from app.publication_queue.stock_timing import cutoff
from app.services.cloudflare_billing_evidence import BillingFreeProof
from f6_tests.test_marked_stock_scheduler import stock_spec


def grant_for(spec, scope):
    return dict(
        plan=spec.plan_hash(),
        occurrence=str(spec.occurrence),
        source_tree=spec.identity_source_tree,
        image=spec.image,
        provider="cloudflare",
        account=spec.generation_account,
        route="cloudflare-direct-workers-ai/catruler-stock-v1",
        profile=authority.request_profile(spec),
        phases=["claim", "bootstrap", "reserve", "wire"],
        pool=scope.pool,
        day=scope.utc_day.isoformat(),
        units=scope.units,
        allocation=scope.allocation_digest,
        coverage=scope.coverage,
        balance=scope.balance,
        image_cost=scope.image_cost,
        caption_cost=scope.caption_cost,
        observed=scope.observed_at.isoformat(),
        allocation_expires=scope.allocation_expires.isoformat(),
        expires=scope.grant_expires.isoformat(),
        billing_reads=4,
    )


@pytest.mark.parametrize(
    "mutation",
    [None, "challenge", "owner", "phase", "attempt", "credentials", "closed", "grant"],
)
def test_s4_private_ipc_echo_and_kernel_credentials(monkeypatch, mutation):
    async def scenario():
        spec = stock_spec(datetime.now(UTC) + timedelta(minutes=22))
        owner, attempt, run = uuid4(), uuid4(), uuid4()
        seen = []
        identity = (123, 456, 789)

        class FakeAuthority:
            async def issue(self, request):
                seen.append(request.copy())
                if mutation in ("challenge", "owner", "phase", "attempt"):
                    request[mutation] = "different"
                now = datetime.now(UTC)
                return dict(
                    request=request,
                    grant="unverified" if mutation == "grant" else "f" * 64,
                    day=now.date().isoformat(),
                    until=(now + timedelta(seconds=5)).isoformat(),
                    observed=now.isoformat(),
                    expires=(now + timedelta(seconds=300)).isoformat(),
                )

        class Child:
            family = socket.AF_UNIX

            def getsockopt(self, level, option):
                assert (level, option) == (socket.SOL_SOCKET, socket.SO_TYPE)
                return socket.SOCK_SEQPACKET

            def getsockname(self):
                return ""

            getpeername = getsockname

            def setblocking(self, value):
                assert value is False

        class Peer:
            def __init__(self, request):
                self.request = request

            def recvmsg(self, size, ancillary_size):
                raw, self.request = self.request, b""
                pid, uid, gid = identity
                credentials = struct.pack(
                    "3i", pid + int(mutation == "credentials"), uid, gid
                )
                return (
                    raw,
                    [(socket.SOL_SOCKET, socket.SCM_CREDENTIALS, credentials)],
                    0,
                    None,
                )

            def send(self, raw):
                nonlocal response
                response = raw
                return len(raw)

        response = b""

        async def send(sock, request):
            if mutation != "closed":
                await authority.serve_stock_authority(
                    Peer(request), identity, FakeAuthority(), lambda: False
                )

        async def recv(sock, cap):
            return response

        loop = SimpleNamespace(sock_sendall=send, sock_recv=recv)
        monkeypatch.setattr(
            authority,
            "asyncio",
            SimpleNamespace(
                Lock=asyncio.Lock,
                timeout=asyncio.timeout,
                get_running_loop=lambda: loop,
            ),
        )
        client = authority.StockAuthorityClient(Child(), spec)
        if mutation is None:
            permit = await client.current_stock_authority("wire", owner, attempt, run)
            assert (
                permit.owner == owner
                and permit.attempt == attempt
                and permit.phase == "wire"
            )
            assert len(seen) == 1
        else:
            with pytest.raises((PrepBlockedError, OSError, ValueError)):
                await client.current_stock_authority("wire", owner, attempt, run)
            assert client.failed and await client.cached_billing() is None
            assert len(seen) == (0 if mutation in ("credentials", "closed") else 1)

    asyncio.run(scenario())


def test_s4_kernel_socketpair_credentials():
    async def scenario():
        spec = stock_spec(datetime.now(UTC) + timedelta(minutes=22))
        parent, child = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        with parent, child:
            try:
                parent.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
                client = authority.StockAuthorityClient(child, spec)
            except PermissionError:
                pytest.skip(
                    "sandbox denies SO_PASSCRED or SO_TYPE on an isolated socketpair"
                )
            parent.settimeout(0.1)
            owner, attempt, run = uuid4(), uuid4(), uuid4()
            stop = threading.Event()

            class FakeAuthority:
                async def issue(self, request):
                    now = datetime.now(UTC)
                    return dict(
                        request=request,
                        grant="f" * 64,
                        day=now.date().isoformat(),
                        until=(now + timedelta(seconds=5)).isoformat(),
                        observed=now.isoformat(),
                        expires=(now + timedelta(seconds=300)).isoformat(),
                    )

            def serve():
                asyncio.run(
                    authority.serve_stock_authority(
                        parent,
                        (os.getpid(), os.getuid(), os.getgid()),
                        FakeAuthority(),
                        stop.is_set,
                    )
                )

            server = threading.Thread(target=serve)
            server.start()
            try:
                permit = await client.current_stock_authority(
                    "wire", owner, attempt, run
                )
                assert (permit.owner, permit.attempt) == (owner, attempt)
            finally:
                stop.set()
                server.join(2)
                assert not server.is_alive()

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "mode",
    ["four", "failed", "ack-loss", "grant-moved", "stop", "cutoff", "past-cutoff"],
)
def test_s4_probe_single_flight_and_no_replay(monkeypatch, mode):
    async def scenario():
        start = datetime(2031, 2, 1, 12, tzinfo=UTC)
        now = start
        spec = stock_spec(start + timedelta(seconds=1320))
        owner, run = uuid4(), uuid4()
        trace, probes = [], []
        scope = SimpleNamespace(
            pool="fixture-pool",
            utc_day=now.date(),
            units="synthetic-native-unit",
            allocation_digest="d" * 64,
            coverage="isolated",
            balance=100,
            image_cost=5,
            caption_cost=4,
            observed_at=now - timedelta(seconds=10),
            allocation_expires=now + timedelta(minutes=30),
            grant_expires=now + timedelta(minutes=30),
            profile=authority.request_profile(spec),
            run=None,
            prepare_started=False,
        )
        grant = grant_for(spec, scope)
        scope.grant_digest = digest(authority.canonical(grant))
        ticket = StockTicket(
            spec.plan_hash(), spec.occurrence, now.date(), owner, cutoff(spec, "lease")
        )
        stopped = False

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return now

        class Engine:
            async def execute(self, statement):
                assert str(statement) == "SET LOCAL synchronous_commit=on"

            @asynccontextmanager
            async def connect(self):
                yield self

            @asynccontextmanager
            async def begin(self):
                nonlocal now
                n = len(probes)
                yield self
                if mode == "ack-loss" and len(probes) > n:
                    raise RuntimeError("lost commit ACK")
                if mode in ("cutoff", "past-cutoff") and len(probes) > n:
                    now = start + timedelta(
                        seconds=960, microseconds=mode == "past-cutoff"
                    )

        class Repo:
            key = dict(target=spec.target, due=spec.due)
            engine = Engine()

            async def bound(self, conn, *, locked=False):
                return scope, now

            def current(self, current, at, actual_owner, actual_run):
                check(
                    actual_owner == owner
                    and (actual_run is None or actual_run == scope.run)
                )

        async def sql_row(_conn, sql, p):
            if "count(*)" in sql:
                return SimpleNamespace(
                    used=len(probes), verified=sum(x is not None for x in probes)
                )
            return None

        async def sql_change(_conn, sql, p):
            if "INSERT" in sql:
                assert p["number"] == len(probes) + 1
                probes.append(None)
            else:
                probes[p["number"] - 1] = p["expires"]

        def host():
            check(not stopped)
            return grant

        class Evidence:
            def __init__(self, account, plan, admit, read_secret):
                self.account, self.plan, self.admit = account, plan, admit

            async def get(self):
                deadline = await self.admit()
                assert deadline == start + timedelta(seconds=960)
                assert probes[-1] is None
                trace.append(now)
                await asyncio.sleep(0)
                if mode == "failed":
                    return None
                return BillingFreeProof(
                    self.account, self.plan, now, now + timedelta(seconds=300)
                )

        monkeypatch.setattr(authority, "datetime", Clock)
        monkeypatch.setattr(authority, "row", sql_row)
        monkeypatch.setattr(authority, "change", sql_change)
        repo = Repo()
        repo.spec = spec
        supervisor = authority.StockAuthority(
            repo,
            mode="prepare-run",
            ticket=ticket,
            check_host=host,
            read_secret=lambda: None,
            evidence=Evidence,
        )

        def request(phase):
            return dict(
                plan=spec.plan_hash(),
                occurrence=str(spec.occurrence),
                phase=phase,
                challenge=str(uuid4()),
                owner=str(owner),
                attempt=str(uuid4()) if phase == "reserve" else None,
                run=str(run) if phase == "reserve" else None,
            )

        if mode in ("cutoff", "past-cutoff"):
            now = start + timedelta(seconds=959)
        if mode in ("failed", "ack-loss", "cutoff", "past-cutoff"):
            for _ in range(2):
                with pytest.raises((PrepBlockedError, RuntimeError)):
                    await supervisor.issue(request("bootstrap"))
            assert len(probes) == 1
            assert len(trace) == (1 if mode == "failed" else 0)
            return
        first = await supervisor.issue(request("bootstrap"))
        now += timedelta(seconds=30)
        scope.run, scope.prepare_started = run, True
        if mode in ("grant-moved", "stop"):
            if mode == "stop":
                stopped = True
            else:
                grant["pool"] = "different"
            with pytest.raises(PrepBlockedError):
                await supervisor.issue(request("reserve"))
            assert len(trace) == 1
            return
        reused = await supervisor.issue(request("reserve"))
        assert first["expires"] == reused["expires"]
        for offset in (300, 600, 900):
            now = start + timedelta(seconds=offset)
            proofs = await asyncio.gather(
                *(supervisor.issue(request("reserve")) for _ in range(4))
            )
            assert len({proof["expires"] for proof in proofs}) == 1
        assert [(at - start).total_seconds() for at in trace] == [0, 300, 600, 900]
        assert len(probes) == 4
        now = start + timedelta(seconds=1200)
        with pytest.raises(PrepBlockedError):
            await supervisor.issue(request("reserve"))
        assert len(trace) == 4

    asyncio.run(scenario())


def test_s7_marked_supervisor_handoff_keeps_fence_and_bypasses_legacy_marker(
    monkeypatch,
):
    from tools import catruler_queue_supervisor as supervisor

    now = datetime.now(UTC)
    spec = stock_spec(now + timedelta(seconds=1320 - 1))
    fence = object()
    ticket = StockTicket(
        spec.plan_hash(),
        spec.occurrence,
        spec.prepare_at.date(),
        uuid4(),
        cutoff(spec, "lease"),
    )
    launches = []
    roles = {"provider": "provider", "billing_evidence": {}}

    def read_json(path, stack):
        return roles if path.name == "roles.json" else {"synthetic": "grant"}

    def provision(spec, stack, now, **kw):
        assert not kw.get("billing_admitted")
        return {"mode": kw.get("preflight", False)}, ()

    def launch(actual, stack, payload, fds, mode, **kw):
        assert actual is spec and kw["fence"] is fence
        launches.append((mode, payload["mode"], kw.get("ticket")))
        return ticket if mode == "prepare-claim" else "ready"

    def legacy(*args):
        pytest.fail("marked preparation consulted a legacy marker")

    monkeypatch.setattr(supervisor, "read_json", read_json)
    monkeypatch.setattr(supervisor, "_provision", provision)
    monkeypatch.setattr(supervisor, "_run_child", launch)
    monkeypatch.setattr(
        supervisor, "_check_effect_fence", lambda held: check(held is fence)
    )
    monkeypatch.setattr(supervisor, "_billing_marker_absent", legacy)
    monkeypatch.setattr(supervisor, "_claim_billing", legacy)
    assert supervisor._guarded_tick(spec, preflight=False, fence=fence) == "ready"
    assert launches == [("prepare-claim", True, None), ("prepare-run", False, ticket)]


@pytest.mark.parametrize("cut", [None, "record", "credentials"])
def test_s4_owned_supervisor_authority_with_reserved_record(tmp_path, monkeypatch, cut):
    import subprocess
    import sys

    from app.publication_queue import deployment_resolver
    from tools import catruler_queue_supervisor as supervisor

    state = tmp_path / "billing"
    state.mkdir(mode=0o700)
    (state / supervisor._EFFECT_LOCK).touch(mode=0o600)
    spec = stock_spec(datetime.now(UTC) + timedelta(seconds=1319))
    mode = "prepare-claim"
    raw = supervisor._inflight_record(spec, mode)
    grant = {"synthetic": "stock-grant"}
    cfg = dict(marker="fixture-marker", database=spec.database, role=spec.db_role)
    actual_stat, actual_fstat, actual_lstat = os.stat, os.fstat, type(state).lstat

    def protected_owner(info):
        return SimpleNamespace(
            st_uid=0,
            **{
                name: getattr(info, name)
                for name in (
                    "st_mode",
                    "st_dev",
                    "st_ino",
                    "st_nlink",
                    "st_size",
                    "st_mtime_ns",
                    "st_ctime_ns",
                )
            },
        )

    monkeypatch.setattr(supervisor, "BILLING_STATE", state)
    monkeypatch.setattr(supervisor, "protected_path", lambda path: path)
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    monkeypatch.setattr(os, "fstat", lambda fd: protected_owner(actual_fstat(fd)))
    monkeypatch.setattr(
        os,
        "stat",
        lambda path, *args, **kwargs: (
            protected_owner(actual_stat(path, *args, **kwargs))
            if path in (supervisor._EFFECT_LOCK, supervisor._INFLIGHT)
            and kwargs.get("dir_fd") is not None
            else actual_stat(path, *args, **kwargs)
        ),
    )
    monkeypatch.setattr(
        type(state),
        "lstat",
        lambda path: (
            protected_owner(actual_lstat(path)) if path == state else actual_lstat(path)
        ),
    )
    monkeypatch.setattr(supervisor, "check_local", lambda *_: None)
    monkeypatch.setattr(supervisor, "open_fd", lambda *_: None)
    monkeypatch.setattr(
        supervisor, "load_plan", lambda _: SimpleNamespace(control=spec, run=())
    )
    records = {
        "local.json": {"queue_marker": cfg["marker"]},
        "bundle.json": {},
        "stock-refresh.json": grant,
        "roles.json": {
            "provider": "provider",
            "billing_evidence": {
                "mode": supervisor.MODE,
                "account": spec.generation_account,
                "plan_change_controlled": True,
            },
        },
    }
    monkeypatch.setattr(supervisor, "read_json", lambda path, *_: records[path.name])

    class Engine:
        echo = False
        sync_engine = SimpleNamespace(hide_parameters=True)

        @asynccontextmanager
        async def connect(self):
            yield self

        async def dispose(self):
            pass

    async def check_db(conn, config):
        assert config == cfg

    class Authority:
        def __init__(self, _repo, *, check_host, **_):
            self.check_host = check_host

        async def issue(self, request):
            return {"request": request, "grant": self.check_host()}

    monkeypatch.setattr(deployment_resolver, "_db", lambda data: data)
    monkeypatch.setattr(deployment_resolver, "_engine", lambda _: Engine())
    monkeypatch.setattr(deployment_resolver, "_check_db", check_db)
    monkeypatch.setattr(authority, "StockAuthority", Authority)
    try:
        parent, child = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        parent.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
    except PermissionError:
        pytest.skip("sandbox denies local UNIX credentials")
    parent.settimeout(0.1)
    payload = authority.canonical({"phase": "claim"})
    code = """
import socket, sys
with socket.socket(fileno=int(sys.argv[1])) as child:
    child.settimeout(4)
    child.send(bytes.fromhex(sys.argv[2]))
    sys.stdout.buffer.write(child.recv(4096))
"""
    with parent, child, supervisor._effect_fence() as fence:
        supervisor._check_effect_fence(fence)
        fd = fence.reserve(raw)
        try:
            with pytest.raises(RuntimeError, match="child ownership unresolved"):
                supervisor._check_effect_fence(fence)
            if cut == "record":
                os.pwrite(fd, b"?", 0)
            with subprocess.Popen(
                [sys.executable, "-c", code, str(child.fileno()), payload.hex()],
                pass_fds=(child.fileno(),),
                stdout=subprocess.PIPE,
            ) as proc:
                child.close()
                owned = (
                    proc
                    if cut != "credentials"
                    else SimpleNamespace(pid=proc.pid + 1, poll=proc.poll)
                )
                supervisor._serve_stock_child(
                    parent,
                    owned,
                    SimpleNamespace(pw_uid=os.getuid(), pw_gid=os.getgid()),
                    mode,
                    None,
                    spec,
                    cfg,
                    None,
                    fence,
                    fd,
                    raw,
                    threading.Event(),
                )
                output, _ = proc.communicate(timeout=5)
                assert proc.returncode == 0
            assert output == (
                authority.canonical({"request": {"phase": "claim"}, "grant": grant})
                if cut is None
                else b""
            )
            if cut != "record":
                fence.clear(fd, raw)
                supervisor._check_effect_fence(fence)
        finally:
            os.close(fd)


def test_s4_subscription_cutoff_rechecked_at_get(monkeypatch):
    from app.services import cloudflare_billing_evidence as billing

    async def scenario():
        now = datetime.now(UTC)
        deadline = now + timedelta(seconds=1)
        requests = []

        def synthetic_transport(**_):
            nonlocal now
            now = deadline
            return billing.httpx.MockTransport(requests.append)

        monkeypatch.setattr(billing.httpx, "AsyncHTTPTransport", synthetic_transport)

        async def admit():
            return deadline

        spec = stock_spec(now + timedelta(minutes=22))
        evidence = billing.SubscriptionEvidence(
            spec.generation_account,
            spec.plan_hash(),
            admit,
            lambda: "synthetic",
            clock=lambda: now,
        )
        assert await evidence.get() is None
        assert await evidence.get() is None
        assert requests == []

    asyncio.run(scenario())
