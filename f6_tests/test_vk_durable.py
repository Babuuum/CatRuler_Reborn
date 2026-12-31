"""Set F6_PG16_BIN to a local PG16 bin directory. Never consume a DSN."""

import asyncio
import logging
import os
import re
import socket
import subprocess
import tempfile
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from time import time
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import URL, text
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.services.posters.poster import Platform, VKAdapter
from app.publication_queue.domain import Evidence, Material
from app.publication_queue.vk_adapter import QueueVK
from app.publication_queue.vk_contract import (
    Attempt,
    Committed,
    Intent,
    Observation,
    PhotoRef,
)
from app.publication_queue.vk_queue import BlockedError, VKQueue
from app.publication_queue.vk_worker import VKWorker
from f6_tests.pg_fixture_admission import RECOVERY, RecoveryGate, admit_pair

PACK = Material(tuple(b"\xff\xd8\xff" + bytes([n]) * 12 for n in range(4)), "offline")
SECRET = "SYNTHETIC_opaque-7"
REFS = tuple(PhotoRef(owner, n) for n, owner in enumerate((7, -8, 7, -9), 1))


_FIXTURE_KEYS = ("VK_FIXTURE_PORT", "VK_FIXTURE_PASSWORD", "VK_FIXTURE_MARKER")


def external_cluster(env):
    present = any(key in env for key in _FIXTURE_KEYS)
    if not present:
        return None
    if "F6_PG16_BIN" in env or any(
        key.startswith("PG") or key in ("DATABASE_URL", "DB_DSN") for key in env
    ):
        raise ValueError("ambiguous fixture environment")
    port, password, marker = (env.get(key, "") for key in _FIXTURE_KEYS)
    if not (
        re.fullmatch(r"[1-9][0-9]{0,4}", port)
        and 1024 <= int(port) <= 65535
        and re.fullmatch(r"[a-f0-9]{48}", password)
        and re.fullmatch(r"[a-f0-9]{48}", marker)
        and password != marker
    ):
        raise ValueError("invalid disposable fixture tuple")
    return (
        URL.create(
            "postgresql+asyncpg",
            username="vk_owner",
            password=password,
            host="127.0.0.1",
            port=int(port),
            database="vk_test",
        ),
        marker,
    )


@pytest.fixture(scope="module")
def cluster():
    external = external_cluster(os.environ)
    if external is not None:
        yield external
        return
    if "F6_PG16_BIN" not in os.environ:
        pytest.skip("local disposable PG16 binaries not supplied")
    binaries = Path(os.environ["F6_PG16_BIN"]).resolve()
    with tempfile.TemporaryDirectory(dir="/tmp") as directory:

        def run(program, *args):
            return subprocess.check_output(
                [binaries / program, *args],
                cwd=directory,
                env={"PATH": "/usr/bin:/bin", "LC_ALL": "C", "HOME": directory},
            )

        assert b" 16." in run("postgres", "--version")
        run(
            "initdb",
            "-D",
            "data",
            "-U",
            "vk_owner",
            "--auth-local=trust",
            "--auth-host=reject",
            "-E",
            "UTF8",
        )
        run(
            "pg_ctl",
            "-D",
            "data",
            "-l",
            "log",
            "-o",
            f"-h '' -k {directory} -p 57934",
            "-w",
            "start",
        )
        try:
            run("createdb", "-h", directory, "-p", "57934", "-U", "vk_owner", "vk_test")
            yield (
                URL.create(
                    "postgresql+asyncpg",
                    username="vk_owner",
                    database="vk_test",
                    query={"host": directory, "port": "57934"},
                ),
                None,
            )
        finally:
            run("pg_ctl", "-D", "data", "-m", "fast", "-w", "stop")


def legacy_vk_schema():
    """Historical bare VK/retention fixture, not the marked-stock recovery schema.

    Marked stock and READY transfer use their own actual-PG fixtures. Installing
    those incompatible catalog additions into historical admin or worker tests
    would test the wrong deployment mode and correctly hit admission guards.
    """
    schema = (
        Path(__file__).parents[1] / "app/publication_queue/schema.sql"
    ).read_text()
    end = "-- END PHOTO RETENTION V1\n"
    assert schema.count(end) == 1
    baseline = schema.split(end, 1)[0] + end
    assert "CREATE TABLE publication_f6.stock_plan" not in baseline
    return baseline


async def scenario(cluster_config, check):
    url, marker = cluster_config

    def make_engine(timeout):
        return create_async_engine(
            url, hide_parameters=True, connect_args={"timeout": timeout}
        )

    original_connect = socket.socket.connect
    original_connect_ex = socket.socket.connect_ex
    allowed = (
        ("127.0.0.1", url.port)
        if marker is not None
        else f"{url.query['host']}/.s.PGSQL.{url.query['port']}"
    )

    def guard(original):
        def connect(sock, address):
            if address != allowed:
                raise RuntimeError("non-fixture socket blocked")
            return original(sock, address)

        return connect

    async def verify_connection(c):
        identity = await c.execute(
            text(
                """SELECT current_user,session_user,current_database(),
            current_setting('server_version_num')::int / 10000,
            host(inet_server_addr()),inet_server_port(),
            shobj_description(d.oid, 'pg_database'),pg_backend_pid()
            FROM pg_database d WHERE d.datname=current_database()"""
            )
        )
        row = identity.one()
        if row[:-1] != (
            "vk_owner",
            "vk_owner",
            "vk_test",
            16,
            row[4] if marker and row[4] else None,
            5432 if marker else None,
            marker,
        ):
            raise RuntimeError("disposable PostgreSQL identity mismatch")
        return row[-1]

    socket.socket.connect = guard(original_connect)
    socket.socket.connect_ex = guard(original_connect_ex)
    schema_ready = False
    pair = None
    f = None
    try:
        # Only the owned loopback fixture can use the separate proof socket.
        gate = RECOVERY if marker is not None else RecoveryGate()
        pair = await admit_pair(make_engine, verify_connection, gate)
        engine, observer = pair.engine, pair.observer
        async with pair as c:
            # Irreversible boundary: no retry handler encloses this write.
            raw = await c.get_raw_connection()
            await raw.driver_connection.execute(legacy_vk_schema())
        schema_ready = True
        f = Fixture(engine, observer)
        await f.seed()
        await check(f)
        assert f.unlocked_count == len(f.calls)
        async with observer.begin() as c:
            for table in ("vk_item", "vk_run", "vk_intent", "appointment", "event"):
                rows = await c.execute(
                    text(f"SELECT row_to_json(t)::text FROM publication_f6.{table} t")
                )
                assert all(
                    SECRET not in row and "https://" not in row for (row,) in rows
                )
    finally:
        try:
            if schema_ready:
                if f is not None:
                    for role, extra in f.runtime_resources:
                        await extra.dispose()
                        await f.sql(f"DROP OWNED BY {role}")
                        await f.sql(f"DROP ROLE {role}")
                async with engine.begin() as c:
                    await verify_connection(c)
                    await c.execute(text("DROP SCHEMA publication_f6 CASCADE"))
        finally:
            try:
                if pair is not None:
                    await pair.dispose()
            finally:
                socket.socket.connect = original_connect
                socket.socket.connect_ex = original_connect_ex


class Fixture:
    def __init__(self, engine, observer):
        self.engine, self.observer = engine, observer
        self.runtime_resources = []
        self.queue = VKQueue(engine, self.evidence) if engine is not None else None
        self.calls = []
        self.unlocked_count = 0
        self.posts = set()
        self.reads = []
        self.fault = None
        self.proof = {}
        self.key = False
        self.wire = VKAdapter(Platform("vk", "7", SECRET, SECRET, True), 30)

    async def evidence(self):
        return self.e

    async def sql(self, sql, **params):
        async with self.observer.begin() as c:
            return await c.execute(text(sql), params)

    async def seed(self):
        self.due = (
            await self.sql("SELECT clock_timestamp()-interval '1 second'")
        ).scalar_one()
        self.e = Evidence(
            "one", 1, "test", "model", self.due + timedelta(minutes=10), True, True, 7
        )
        await self.sql("INSERT INTO publication_f6.free_policy VALUES ('test',10)")
        await self.sql(
            """INSERT INTO publication_f6.target VALUES ('one',1,false,true,true,true,'test','model',7)"""
        )
        await self.sql(
            """INSERT INTO publication_f6.appointment
            (target,due,prepare_at,deadline,state,epoch,wall_group_id,prepare_started,caption,frames,frame_hashes)
            VALUES ('one',:due,:due,CAST(:due AS timestamptz)+interval '5 minutes',
            'ready',1,7,true,:caption,:frames,:hashes)""",
            due=self.due,
            caption=PACK.caption,
            frames=list(PACK.frames),
            hashes=list(PACK.hashes()),
        )

    async def unlocked(self):
        async with self.observer.begin() as c:
            for table in ("target", "appointment", "vk_item", "vk_intent"):
                await c.execute(
                    text(f"SELECT * FROM publication_f6.{table} FOR UPDATE NOWAIT")
                )

    async def serve(self, request):
        stage = {
            "photos.getWallUploadServer": "grant",
            "photos.saveWallPhoto": "save",
            "wall.post": "wall",
        }.get(request.url.path.split("/")[-1], "upload")
        self.calls.append(stage)
        n = self.calls.count(stage)
        await self.unlocked()
        self.unlocked_count += 1
        assert request.method == "POST"
        if stage == "wall":
            if self.observer is not None:
                assert (
                    (
                        await self.sql(
                            """SELECT count(*) FROM publication_f6.event
                    WHERE kind='transport_started'"""
                        )
                    ).scalar_one()
                    == 0
                )
            self.posts.add(91)
        if self.fault == (stage, n):
            raise httpx.ReadTimeout(SECRET)
        if stage == "grant":
            body = {
                "response": {
                    "upload_url": f"https://upload.vk.com/image/{n}?k={SECRET}"
                }
            }
        elif stage == "upload":
            if self.fault == "retry":
                return httpx.Response(503)
            body = {"photo": SECRET, "server": 1, "hash": SECRET}
        elif stage == "save":
            ref = REFS[n - 1]
            photo = {"owner_id": ref.owner, "id": ref.photo}
            if self.key:
                photo["access_key"] = SECRET
            body = {"response": [photo]}
        else:
            body = {"response": {"post_id": 91}}
        return httpx.Response(200, json=body)

    async def read(self, owner, post, invocation):
        async def lookup(request):
            self.reads.append((owner, post))
            await self.unlocked()
            assert request.method == "GET" and request.url.path == "/wall/-7/91"
            return httpx.Response(
                200,
                json=dict(
                    owner=-7,
                    post=91,
                    visible=91 in self.posts,
                    observed=int(time()),
                    refs=[[r.owner, r.photo] for r in REFS],
                    caption=PACK.caption,
                ),
            )

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lookup),
            timeout=httpx.Timeout(30, connect=5),
            trust_env=False,
        ) as client:
            response = await client.get(f"https://observer.invalid/wall/{owner}/{post}")
        data = response.json()
        data["refs"] = tuple(PhotoRef(*pair) for pair in data["refs"])
        return replace(Observation(**data, invocation=invocation), **self.proof)

    def worker(self):
        return VKWorker(
            self.queue, self.wire, httpx.MockTransport(self.serve), self.read
        )

    async def restart(self):
        before = self.calls.copy()
        self.queue = VKQueue(self.observer, self.evidence)
        assert await self.worker().send_once(self.due) == "idle"
        assert self.calls == before


@pytest.mark.parametrize("key", [False, True])
def test_known_only(cluster, key, caplog, capsys):
    caplog.set_level(logging.INFO)

    async def check(f):
        f.key = key
        f.proof = {"visible": False}
        assert await f.worker().send_once(f.due) == "accepted_unverified"
        assert f.calls == ["grant", "upload", "save"] * 4 + ["wall"]
        assert (
            await f.sql(
                "SELECT count(*) FROM publication_f6.event WHERE kind='transport_started'"
            )
        ).scalar_one() == 1
        rows = await f.sql(
            """SELECT photo_owner,photo_id,requires_access_key,frame_hash
            FROM publication_f6.vk_item ORDER BY ordinal"""
        )
        assert rows.all() == [
            (r.owner, r.photo, key, h) for r, h in zip(REFS, PACK.hashes())
        ]
        await f.restart()
        for bad in (
            dict(owner=7),
            dict(post=92),
            dict(caption="wrong"),
            dict(observed=1),
            dict(refs=REFS[::-1]),
            dict(refs=REFS[:-1]),
        ):
            f.proof = bad
            assert await f.worker().verify_known(f.due, "one") == "accepted_unverified"
        f.proof = {}
        assert await f.worker().verify_known(f.due, "one") == "confirmed"
        assert len(f.reads) == 8 and f.calls.count("wall") == 1

    asyncio.run(scenario(cluster, check))
    assert SECRET not in repr((caplog.text, capsys.readouterr()))


@pytest.mark.parametrize(
    "fault",
    [("grant", 1), ("upload", 1), ("save", 1), ("save", 2), ("wall", 1), "retry"],
)
def test_unknown_stops(cluster, fault, caplog, capsys):
    async def check(f):
        f.fault = fault
        assert await f.worker().send_once(f.due) == (
            "unknown" if fault == ("wall", 1) else "upload_unknown"
        )
        if fault == "retry":
            assert f.calls == ["grant", "upload"] * 3
        else:
            assert f.calls[-1] == fault[0] and f.calls.count(fault[0]) == fault[1]
        if fault == ("save", 2):
            assert (
                await f.sql("SELECT saved FROM publication_f6.vk_item ORDER BY ordinal")
            ).scalars().all() == [True, False, False, False]
        await f.restart()
        assert await f.worker().verify_known(f.due, "one") == "no_known_receipt"
        assert not f.reads

    asyncio.run(scenario(cluster, check))
    assert SECRET not in repr((caplog.text, capsys.readouterr()))


@pytest.mark.parametrize("stage", ["temp", "save", "wall"])
def test_commit_ack_lost(cluster, stage):
    async def check(f):
        reserve = f.queue.reserve
        visible = []

        async def lost(lease, request, previous):
            ack = await reserve(lease, request, previous)
            assert ack.request is request
            if request.stage == stage:
                visible.append(
                    (
                        await f.sql(
                            """SELECT outcome FROM publication_f6.vk_intent
                    WHERE stage=:stage AND finished_at IS NULL""",
                            stage=stage,
                        )
                    ).scalar_one()
                )
                raise TimeoutError(SECRET)
            return ack

        f.queue.reserve = lost
        result = await f.worker().send_once(f.due)
        assert (
            result
            == {
                "temp": "upload_unknown",
                "save": "save_intent_unresolved",
                "wall": "unknown",
            }[stage]
        )
        assert visible == ["unknown"]
        assert (
            f.calls
            == {
                "temp": [],
                "save": ["grant", "upload"],
                "wall": ["grant", "upload", "save"] * 4,
            }[stage]
        )
        if stage == "wall":
            assert not (
                await f.sql(
                    "SELECT EXISTS(SELECT 1 FROM publication_f6.event WHERE kind='transport_started')"
                )
            ).scalar_one()
        if stage == "save":
            assert (
                await f.sql(
                    "SELECT outcome,wire_started FROM publication_f6.vk_intent WHERE stage='temp'"
                )
            ).one() == ("ok", True)
        await f.restart()

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize("mode", ["denial", "rollback", "ack_absent", "stale"])
def test_save_missing_ack_preserves_only_authorized_temp(cluster, mode):
    async def check(f):
        reserve = f.queue.reserve
        close = f.queue._close

        async def rollback_after_close(*args, **kwargs):
            await close(*args, **kwargs)
            raise BlockedError

        async def unconfirmed(lease, request, previous):
            if request.stage != "save":
                return await reserve(lease, request, previous)
            if mode == "denial":
                return None
            if mode == "rollback":
                f.queue._close = rollback_after_close
                try:
                    return await reserve(lease, request, previous)
                finally:
                    f.queue._close = close
            if mode == "stale":
                f.e = replace(f.e, epoch=f.e.epoch + 1)
            raise TimeoutError(SECRET)

        f.queue.reserve = unconfirmed
        assert await f.worker().send_once(f.due) == "temp_observed/save_unconfirmed"
        assert f.calls == ["grant", "upload"]
        assert (
            await f.sql(
                "SELECT stage,outcome,wire_started FROM publication_f6.vk_intent"
            )
        ).all() == [
            ("temp", "unknown", None) if mode == "stale" else ("temp", "ok", True)
        ]
        await f.restart()

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize(
    "mode", ["partial", "ambient", "dual", "bad-port", "same-secret"]
)
def test_external_fixture_rejects_bad_config(mode):
    env = dict(zip(_FIXTURE_KEYS, ("12345", "a" * 48, "b" * 48)))
    if mode == "partial":
        del env[_FIXTURE_KEYS[-1]]
    elif mode == "ambient":
        env["PGHOST"] = "127.0.0.1"
    elif mode == "dual":
        env["F6_PG16_BIN"] = "/missing"
    elif mode == "bad-port":
        env[_FIXTURE_KEYS[0]] = "65536"
    else:
        env[_FIXTURE_KEYS[-1]] = env[_FIXTURE_KEYS[1]]
    with pytest.raises(ValueError):
        external_cluster(env)


def test_wrong_marker_does_not_apply_schema(cluster):
    if cluster[1] is None:
        return

    async def check(_):
        pytest.fail("scenario must stop before DDL and seed")

    async def run():
        with pytest.raises(RuntimeError, match="identity mismatch"):
            await scenario((cluster[0], "0" * 48), check)
        engine = create_async_engine(cluster[0], hide_parameters=True)
        try:
            async with engine.connect() as conn:
                assert (
                    await conn.scalar(text("SELECT to_regnamespace('publication_f6')"))
                    is None
                )
        finally:
            await engine.dispose()

    asyncio.run(run())


@pytest.mark.parametrize(
    "mode",
    [
        "claim",
        "duplicate",
        "rollback",
        "lease",
        "owner",
        "epoch",
        "gate",
        "scope",
        "expiry",
        "deadline",
        "material",
        "attempt",
    ],
)
def test_exclusion(cluster, mode):
    async def check(f):
        barrier = asyncio.Barrier(2)

        async def race():
            await barrier.wait()
            return await f.queue.claim(f.due)

        if mode == "claim":
            leases = await asyncio.gather(race(), race())
            assert leases.count(None) == 1
            return
        lease = await f.queue.claim(f.due)
        if mode == "rollback":
            await f.sql(
                """ALTER TABLE publication_f6.vk_intent ADD CONSTRAINT force_abort
                CHECK (stage <> 'temp')"""
            )
        elif mode == "scope":
            f.e = replace(f.e, scoped=False)
        elif mode == "material":
            lease = replace(
                lease,
                attempt=replace(
                    lease.attempt, material=replace(PACK, caption="changed")
                ),
            )
        elif mode == "attempt":
            lease = replace(lease, attempt=replace(lease.attempt, key=uuid4()))
        elif mode in ("owner", "epoch", "gate", "lease"):
            await f.sql(
                {
                    "owner": "UPDATE publication_f6.appointment SET owner=gen_random_uuid()",
                    "epoch": "UPDATE publication_f6.target SET epoch=2",
                    "gate": "UPDATE publication_f6.target SET armed=false",
                    "lease": "UPDATE publication_f6.appointment SET lease_until=clock_timestamp()",
                }[mode]
            )

        async def commit(request):
            if request.stage != "temp":
                return None
            if mode == "duplicate":
                await barrier.wait()
            try:
                return await f.queue.reserve(lease, request, None)
            finally:
                if mode == "duplicate":
                    await barrier.wait()

        async def send():
            return await QueueVK(
                lease.attempt, f.wire, httpx.MockTransport(f.serve), commit
            ).save(1)

        if mode == "duplicate":
            await asyncio.gather(send(), send())
            assert f.calls == ["grant", "upload"]
            return
        if mode in ("expiry", "deadline"):
            async with f.observer.begin() as c:
                await c.execute(
                    text("SELECT * FROM publication_f6.appointment FOR UPDATE")
                )
                cutoff = (
                    await c.execute(
                        text("SELECT clock_timestamp()+interval '0.5 seconds'")
                    )
                ).scalar_one()
                if mode == "expiry":
                    f.e = replace(f.e, expires=cutoff)
                else:
                    await c.execute(
                        text("UPDATE publication_f6.appointment SET deadline=:d"),
                        dict(d=cutoff),
                    )
                task = asyncio.create_task(send())
                async with asyncio.timeout(3):
                    while not (
                        await c.execute(
                            text(
                                """SELECT EXISTS (SELECT FROM pg_stat_activity
                        WHERE datname=current_database() AND wait_event_type='Lock' AND pid<>pg_backend_pid())"""
                            )
                        )
                    ).scalar_one():
                        await c.execute(text("SELECT pg_stat_clear_snapshot()"))
                        await asyncio.sleep(0.01)
                await c.execute(text("SELECT pg_sleep(0.55)"))
            await task
        else:
            await send()
        assert not f.calls
        assert not (
            await f.sql("SELECT count(*) FROM publication_f6.vk_intent")
        ).scalar_one()

    asyncio.run(scenario(cluster, check))


def test_stage_cas_and_lost_handles(cluster):
    async def check(f):
        lease = await f.queue.claim(f.due)
        pending = None

        async def commit(request):
            nonlocal pending
            ack = await f.queue.reserve(lease, request, pending)
            pending = request
            return ack

        transport = httpx.MockTransport(f.serve)
        adapter = QueueVK(lease.attempt, f.wire, transport, commit)
        saved = []
        for n in range(1, 5):
            result = await adapter.save(n)
            item = result.value
            assert item.requires_access_key is False
            for bad in (
                replace(item, ordinal=n + 1),
                replace(item, requires_access_key=None),
                replace(item, attempt=replace(item.attempt, key=uuid4())),
            ):
                with pytest.raises(BlockedError):
                    await f.queue.finish(lease, pending, replace(result, value=bad))
            assert await f.queue.finish(lease, pending, result)
            with pytest.raises(BlockedError):
                await f.queue.finish(lease, pending, result)
            saved.append(replace(item, handle=None))
            pending = None
        with pytest.raises(BlockedError):
            await commit(Intent(lease.attempt, "wall", refs=REFS[::-1]))
        restored = QueueVK(lease.attempt, f.wire, transport, commit)
        assert not (await restored.wall(tuple(saved))).value
        assert f.calls == ["grant", "upload", "save"] * 4
        await f.restart()
        assert not (
            await f.sql(
                "SELECT count(*) FROM publication_f6.vk_intent WHERE stage='wall'"
            )
        ).scalar_one()

    asyncio.run(scenario(cluster, check))


def test_wire_counter_before_dedup_and_private_url(caplog, capsys):
    caplog.set_level(logging.INFO)

    async def check():
        f = Fixture(None, None)

        async def unlocked():
            pass

        f.unlocked = unlocked
        for _ in range(2):
            await f.serve(httpx.Request("POST", "https://api.vk.com/method/wall.post"))
        assert f.calls == ["wall", "wall"] and f.posts == {91}
        f.key = True

        async def commit(request):
            return Committed(request)

        adapter = QueueVK(
            Attempt(uuid4(), 7, PACK), f.wire, httpx.MockTransport(f.serve), commit
        )
        result = await adapter.save(1)
        assert result.value.requires_access_key is True
        assert SECRET not in repr(result)

    asyncio.run(check())
    assert SECRET not in repr((caplog.text, capsys.readouterr()))
