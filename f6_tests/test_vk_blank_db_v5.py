"""Real isolated PG16 V5 CHECK and queue close/commit boundaries; no providers."""

import asyncio
import struct
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine

from app.publication_queue import vk_diagnostics as diag
from app.publication_queue.vk_contract import (
    Committed,
    Intent,
    Outcome,
    Reason,
    Result,
    Stage,
    StageResult,
    Wire,
)
from app.publication_queue.vk_queue import (
    _DIAGNOSTIC_CATALOG_SHA,
    BlockedError,
    VKQueue,
    diagnostic_catalog_sha,
    diagnostic_schema_ready,
)
from f6_tests.test_vk_durable import cluster, scenario  # noqa: F401

V4_SHA = "f65323241e52ec2f9ec700c9ca45132d80db1c417895f23f4ef04d20c04adf5e"
V5_SHA = "9b8aaff2e73bcf032e9c9f4302500a14e26fc6bb75df6c183a317287eed0d4cf"
GRANT = StageResult(Stage.GRANT, Wire.STARTED, Outcome.OK, Reason.SUCCESS)
BLANK = StageResult(Stage.TEMP, Wire.STARTED, Outcome.RETRYABLE_TEMP, Reason.TEMP_BLANK)
TRANSIENT = StageResult(
    Stage.TEMP, Wire.STARTED, Outcome.RETRYABLE_TEMP, Reason.TRANSIENT_HTTP
)


def capsule(lease, occurrence, invocation, ordinal=1, seq=1, fmt=1, shared=False):
    """SQL fixture bytes, intentionally not private transport authority."""
    seconds, micros = diag.due_key(lease.due)
    header = struct.pack(
        "!B16s16sqIB", 5, invocation.bytes, occurrence.bytes, seconds, micros, 2
    )
    prefix = struct.Struct("!16s16sQBBBIIHBBQBB6B9B")
    grant = prefix.pack(
        lease.attempt.key.bytes,
        lease.owner.bytes,
        lease.epoch,
        ordinal,
        seq,
        1,
        42,
        0xD8008FDF if shared else 0xD8008FFF,
        200,
        0,
        0,
        0,
        0,
        0,
        1,
        1,
        1 if seq == 1 else 3,
        1,
        2,
        2,
        *([0] * 9),
    )
    upload = prefix.pack(
        lease.attempt.key.bytes,
        lease.owner.bytes,
        lease.epoch,
        ordinal,
        seq,
        2,
        77,
        0x400047FF,
        200,
        0,
        0,
        0,
        0,
        0,
        1,
        1,
        0,
        1,
        2,
        2,
        fmt,
        31,
        1,
        7,
        2,
        1,
        1,
        0,
        4,
    )
    result = header + grant + upload
    assert len(result) == 206
    return result


async def restricted(f, role):
    password = uuid4().hex
    await f.sql(f"CREATE ROLE {role} LOGIN NOINHERIT PASSWORD '{password}'")
    for sql in (
        f"GRANT USAGE ON SCHEMA publication_f6 TO {role}",
        f"GRANT SELECT ON publication_f6.appointment,publication_f6.vk_run,publication_f6.vk_item,publication_f6.vk_intent,publication_f6.retired_control_valid TO {role}",
        f"GRANT UPDATE ON publication_f6.appointment,publication_f6.vk_item,publication_f6.vk_intent TO {role}",
        f"GRANT INSERT ON publication_f6.vk_run,publication_f6.vk_item,publication_f6.vk_intent,publication_f6.event,publication_f6.vk_verify_observation TO {role}",
        f"GRANT USAGE ON SEQUENCE publication_f6.event_seq_seq TO {role}",
        f"GRANT EXECUTE ON FUNCTION publication_f6.claim_policy_limit(text,integer,bigint,boolean,text,text) TO {role}",
    ):
        await f.sql(sql)
    engine = create_async_engine(
        f.engine.url.set(username=role, password=password),
        hide_parameters=True,
        connect_args={"timeout": 2},
    )
    f.runtime_resources.append((role, engine))
    async with engine.begin() as conn:
        assert (await conn.execute(text("SELECT current_user,session_user"))).one() == (
            role,
            role,
        )
        assert await diagnostic_schema_ready(conn)
    return engine


def mutate(raw, at, value):
    b = bytearray(raw)
    b[at] = value
    return bytes(b)


def test_pg_v5_exact_check_and_unforgeable_queue_boundary(
    cluster, monkeypatch  # noqa: F811
):
    async def check(f):
        engine = await restricted(f, "vk_temp_blank_v5_worker")
        occurrence, invocation = uuid4(), uuid4()
        queue = VKQueue(engine, f.evidence, diagnostic_scope=(occurrence, invocation))
        lease = await queue.claim(f.due)
        assert lease is not None
        first = Intent(lease.attempt, "temp", 1)
        ack = await queue.reserve(lease, first, None)
        assert type(ack) is Committed and ack.request is first
        good = capsule(lease, occurrence, invocation)
        assert diag.valid_blank_capsule(
            good,
            lease,
            1,
            1,
            occurrence=occurrence,
            invocation=invocation,
        )

        async def close_shape(
            raw,
            reason="temp_blank",
            outcome="retryable_temp",
            grant="ok",
            wire=True,
            ok=False,
        ):
            async with engine.connect() as conn:
                tx = await conn.begin()
                try:
                    query = text(
                        """UPDATE publication_f6.vk_intent
                        SET finished_at=clock_timestamp(),outcome=:outcome,
                            grant_outcome=:grant,wire_started=:wire,
                            diagnostic_reason=:reason,diagnostic_v3=:raw
                        WHERE target=:target AND due=:due AND stage='temp'
                            AND ordinal=1 AND seq=1 AND finished_at IS NULL"""
                    )
                    params = dict(
                        outcome=outcome,
                        grant=grant,
                        wire=wire,
                        reason=reason,
                        raw=raw,
                        target=lease.target,
                        due=lease.due,
                    )
                    if ok:
                        assert (await conn.execute(query, params)).rowcount == 1
                    else:
                        with pytest.raises(DBAPIError) as rejected:
                            await conn.execute(query, params)
                        assert rejected.value.orig.sqlstate == "23514"
                finally:
                    await tx.rollback()

        # SQL is an independent malformed-layout filter, not private authority.
        await close_shape(good, ok=True)
        await close_shape(
            capsule(lease, occurrence, invocation, fmt=2, shared=True), ok=True
        )
        for decision in range(4):
            await close_shape(mutate(good, 205, decision), reason="ambiguous", ok=True)

        corrupt = [
            None,
            b"",
            good[:-1],
            good + b"\x00",
            mutate(good, 0, 4),
            mutate(good, 45, 1),
            bytes([good[0]]) + b"\x00" * 16 + good[17:],
            good[:17] + b"\x00" * 16 + good[33:],
        ]
        for at, value in (
            (40, good[40] ^ 1),
            (44, good[44] ^ 1),
            (46, good[46] ^ 1),
            (62, good[62] ^ 1),
            (85, good[85] ^ 1),
            (86, 2),
            (87, 2),
            (88, 2),
            (93, 0x58),
            (94, 1),
            (95, 0x87),
            (96, 0xFE),
            (98, 201),
            (99, 1),
            (100, 1),
            (108, 1),
            (109, 1),
            (110, 5),
            (111, 0),
            (112, 5),
            (113, 2),
            (114, 2),
            (115, 1),
            (116, 1),
            (117, 1),
            (125, 1),
            (126, good[126] ^ 1),
            (142, good[142] ^ 1),
            (165, good[165] ^ 1),
            (166, 2),
            (167, 2),
            (168, 1),
            (173, 0x50),
            (174, 1),
            (175, 0x46),
            (176, 0xDF),
            (178, 201),
            (179, 1),
            (180, 1),
            (188, 1),
            (189, 1),
            (190, 5),
            (191, 0),
            (192, 2),
            (193, 1),
            (194, 2),
            (195, 1),
            (196, 1),
            (197, 0),
            (198, 30),
            (199, 2),
            (200, 15),
            (201, 3),
            (202, 2),
            (203, 2),
            (204, 1),
            (205, 3),
        ):
            corrupt.append(mutate(good, at, value))
        for raw in corrupt:
            await close_shape(raw)
        for reason in ("success", "transient_http", "ambiguous", None):
            await close_shape(good, reason=reason)
        await close_shape(good, outcome="unknown")
        await close_shape(good, grant=None)
        await close_shape(good, wire=False)
        assert (
            await f.sql(
                "SELECT finished_at,outcome,diagnostic_reason FROM publication_f6.vk_intent"
            )
        ).one() == (None, "unknown", None)

        # A forged StageResult AND exact SQL-valid capsule cannot authorize a
        # successor because no actual private transport receipt was activated.
        monkeypatch.setattr(queue, "diagnostic_capsule", lambda *a, **k: good)
        second = Intent(lease.attempt, "temp", 1, 2, prior=(GRANT, BLANK))
        with pytest.raises(BlockedError):
            await queue.reserve(lease, second, first)
        assert (
            await f.sql("SELECT seq,finished_at,outcome FROM publication_f6.vk_intent")
        ).all() == [(1, None, "unknown")]
        forged = Intent(
            lease.attempt,
            "temp",
            1,
            2,
            prior=(
                GRANT,
                StageResult(
                    Stage.TEMP, Wire.STARTED, Outcome.RETRYABLE_TEMP, "temp_blank"
                ),
            ),
        )
        with pytest.raises(BlockedError):
            await queue.reserve(lease, forged, first)

        # Preserve stock retry when no new proof exists. First prove atomic
        # rollback of a prior close when successor INSERT CAS conflicts.
        monkeypatch.setattr(queue, "diagnostic_capsule", lambda *a, **k: None)
        await f.sql(
            """INSERT INTO publication_f6.vk_intent
            (target,due,stage,ordinal,seq,attempt,owner,epoch)
            VALUES (:target,:due,'temp',1,2,:attempt,:owner,:epoch)""",
            target=lease.target,
            due=lease.due,
            attempt=lease.attempt.key,
            owner=lease.owner,
            epoch=lease.epoch,
        )
        stock_second = Intent(lease.attempt, "temp", 1, 2, prior=(GRANT, TRANSIENT))
        with pytest.raises(BlockedError):
            await queue.reserve(lease, stock_second, first)
        assert (
            await f.sql(
                "SELECT seq,finished_at,outcome FROM publication_f6.vk_intent ORDER BY seq"
            )
        ).all() == [(1, None, "unknown"), (2, None, "unknown")]
        assert not f.calls

    asyncio.run(scenario(cluster, check))


def test_pg_v5_stock_retry_ack_and_no_fourth(cluster):  # noqa: F811
    async def check(f):
        engine = await restricted(f, "vk_temp_v5_stock_worker")
        queue = VKQueue(engine, f.evidence)
        lease = await queue.claim(f.due)
        first = Intent(lease.attempt, "temp", 1)
        second = Intent(lease.attempt, "temp", 1, 2, prior=(GRANT, TRANSIENT))
        third = Intent(
            lease.attempt, "temp", 1, 3, prior=second.prior + (GRANT, TRANSIENT)
        )
        fourth = Intent(
            lease.attempt, "temp", 1, 4, prior=third.prior + (GRANT, TRANSIENT)
        )
        for request, prev in ((first, None), (second, first), (third, second)):
            ack = await queue.reserve(lease, request, prev)
            assert type(ack) is Committed and ack.request is request
        with pytest.raises(BlockedError):
            await queue.reserve(lease, fourth, third)
        with pytest.raises(BlockedError):
            await queue.finish(
                lease,
                third,
                Result(
                    Stage.TEMP,
                    Wire.STARTED,
                    Outcome.RETRYABLE_TEMP,
                    Reason.TEMP_BLANK,
                    third.prior + (GRANT,),
                ),
            )
        assert (
            await f.sql(
                "SELECT seq,outcome,diagnostic_reason FROM publication_f6.vk_intent ORDER BY seq"
            )
        ).all() == [
            (1, "retryable_temp", "transient_http"),
            (2, "retryable_temp", "transient_http"),
            (3, "unknown", None),
        ]
        assert not await queue.finish(
            lease,
            third,
            Result(
                Stage.TEMP,
                Wire.STARTED,
                Outcome.RETRYABLE_TEMP,
                Reason.TRANSIENT_HTTP,
                third.prior + (GRANT,),
            ),
        )
        assert (
            await f.sql(
                "SELECT state,dispatch_started,post_id FROM publication_f6.appointment"
            )
        ).one() == ("upload_unknown", False, None)
        assert (
            await f.sql("SELECT count(*) FROM publication_f6.vk_intent")
        ).scalar_one() == 3
        assert not f.calls

    asyncio.run(scenario(cluster, check))


def test_pg_v5_incumbent_single_check_migration_and_rollback(cluster):  # noqa: F811
    async def check(f):
        schema = (
            Path("app/publication_queue/schema.sql")
            .read_text()
            .split("-- BEGIN VK TEMP BLANK DIAGNOSTICS V5")[0]
        )
        migration = Path("deploy/catruler-queue/vk-temp-diagnostics-v5.sql").read_text()
        assert migration.endswith("COMMIT;\n") and migration.count("\nCOMMIT;\n") == 1
        async with f.engine.begin() as conn:
            raw = (await conn.get_raw_connection()).driver_connection
            await raw.execute("DROP SCHEMA publication_f6 CASCADE")
            await raw.execute(schema)
        await f.seed()
        f.queue = VKQueue(f.engine, f.evidence, diagnostic_scope=(uuid4(), uuid4()))
        occurrence, invocation = f.queue._diagnostic_scope
        f.fault = ("upload", 2)
        with diag.collect(diag.Collector(f.e.target, f.due, occurrence, invocation)):
            assert await f.worker().send_once(f.due) == "upload_unknown"
        role = "vk_v5_incumbent"
        password = uuid4().hex
        await f.sql(f"CREATE ROLE {role} LOGIN NOINHERIT PASSWORD '{password}'")
        incumbent = create_async_engine(
            f.engine.url.set(username=role, password=password),
            hide_parameters=True,
            connect_args={"timeout": 2},
        )
        # scenario owns cleanup of schema; reassign before role cleanup.
        try:
            for sql in (
                f"ALTER TABLE publication_f6.event OWNER TO {role}",
                f"ALTER TABLE publication_f6.vk_intent OWNER TO {role}",
                f"ALTER TABLE publication_f6.vk_verify_observation OWNER TO {role}",
                f"ALTER FUNCTION publication_f6.vk_seal() OWNER TO {role}",
                f"ALTER SCHEMA publication_f6 OWNER TO {role}",
            ):
                await f.sql(sql)
            catalog_sql = Path(
                "deploy/catruler-queue/admin-prep/partial-prewall-fixture/catalog_item_digests.sql"
            ).read_text()

            async def projection():
                cat = (await f.sql(catalog_sql)).scalars().all()
                names = (
                    (
                        await f.sql(
                            "SELECT tablename FROM pg_tables WHERE schemaname='publication_f6' ORDER BY tablename"
                        )
                    )
                    .scalars()
                    .all()
                )
                assert all(n.isidentifier() and n.isascii() for n in names)
                rows = {
                    n: tuple(
                        (
                            await f.sql(
                                f"SELECT row_to_json(t)::text FROM publication_f6.{n} t ORDER BY row_to_json(t)::text"
                            )
                        ).scalars()
                    )
                    for n in names
                }
                seq = (
                    await f.sql(
                        "SELECT last_value,is_called FROM publication_f6.event_seq_seq"
                    )
                ).one()
                roles = (
                    await f.sql(
                        "SELECT rolname,rolsuper,rolcreaterole,rolcreatedb,rolinherit,rolcanlogin FROM pg_roles WHERE rolname=:role",
                        role=role,
                    )
                ).one()
                return cat, rows, seq, roles

            before = await projection()
            async with f.engine.begin() as conn:
                assert await diagnostic_catalog_sha(conn) == V4_SHA

            async def apply(engine, script, expected_failure=None, rollback=False):
                async with engine.connect() as conn:
                    raw = (await conn.get_raw_connection()).driver_connection
                    if expected_failure:
                        with pytest.raises(Exception) as rejected:
                            try:
                                await raw.execute(script)
                            finally:
                                if raw.is_in_transaction():
                                    await raw.execute("ROLLBACK")
                        assert rejected.value.sqlstate == expected_failure
                    else:
                        await raw.execute(script)
                        if rollback:
                            assert raw.is_in_transaction()
                            assert (
                                await raw.fetchval(
                                    "SELECT encode(sha256(convert_to(pg_get_constraintdef(oid,false),'UTF8')),'hex') FROM pg_constraint WHERE conrelid='publication_f6.vk_intent'::regclass AND conname='vk_intent_diagnostic_v1'"
                                )
                                == "95f0357fc494b252d85beba341eb68a01698d878570e87be0cbebf0afc075d2d"
                            )
                            await raw.execute("ROLLBACK")

            await apply(f.engine, migration, "42501")
            assert await projection() == before
            await apply(incumbent, migration[: -len("COMMIT;\n")], rollback=True)
            assert await projection() == before
            await apply(incumbent, migration)
            async with incumbent.begin() as conn:
                assert (
                    await diagnostic_catalog_sha(conn)
                    == V5_SHA
                    == _DIAGNOSTIC_CATALOG_SHA
                )
            after = await projection()
            import json

            a = {tuple(json.loads(x)["key"]): json.loads(x) for x in before[0]}
            b = {tuple(json.loads(x)["key"]): json.loads(x) for x in after[0]}
            assert set(a) == set(b) and {k for k in a if a[k] != b[k]} == {
                ("constraint", "publication_f6", "vk_intent", "vk_intent_diagnostic_v1")
            }
            assert before[1:] == after[1:]
            await apply(incumbent, migration, "23514")
            assert await projection() == after
        finally:
            await incumbent.dispose()
            await f.sql(f"REASSIGN OWNED BY {role} TO vk_owner")
            await f.sql(f"DROP OWNED BY {role}")
            await f.sql(f"DROP ROLE {role}")

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize("mode", ["success", "lose_ack", "margin_pre", "margin_final"])
def test_pg_v5_actual_private_blank_commit_ack_and_terminal(
    cluster, mode  # noqa: F811
):
    import json

    import httpx

    from app.core.services.posters.poster import Platform, VKAdapter
    from app.publication_queue import runtime, runtime_vk
    from app.publication_queue.vk_worker import VKWorker
    from f6_tests.test_vk_durable import SECRET
    from f6_tests.test_vk_temp_blank_v5 import Stream

    async def check(f):
        engine = await restricted(f, "vk_temp_v5_actual_worker")
        occurrence, invocation = uuid4(), uuid4()
        queue = VKQueue(engine, f.evidence, diagnostic_scope=(occurrence, invocation))
        modes = iter(("blank", "valid", "blank", "blank", "blank"))
        closed = []
        leaf_count = 0

        async def gate():
            await f.unlocked()

        class Leaf(httpx.AsyncBaseTransport):
            def __init__(self, number):
                self.number = number

            @staticmethod
            def reply(value):
                return httpx.Response(
                    200,
                    headers={"Content-Type": "application/json"},
                    stream=Stream(json.dumps(value).encode()),
                )

            async def handle_async_request(self, request):
                await f.unlocked()
                f.unlocked_count += 1
                assert request.method == "POST"
                if request.url.path.endswith("photos.getWallUploadServer"):
                    f.calls.append("grant")
                    n = f.calls.count("grant")
                    # Each retry sees the previously closed attempt and the new
                    # committed open reservation before a provider call is entered.
                    open_rows = (
                        await f.sql(
                            """SELECT ordinal,seq FROM publication_f6.vk_intent
                            WHERE stage='temp' AND finished_at IS NULL"""
                        )
                    ).all()
                    assert len(open_rows) == 1
                    ordinal, seq = open_rows[0]
                    if seq > 1:
                        prior = (
                            await f.sql(
                                """SELECT outcome,diagnostic_reason,diagnostic_v3
                                FROM publication_f6.vk_intent
                                WHERE stage='temp' AND ordinal=:ordinal AND seq=:seq""",
                                ordinal=ordinal,
                                seq=seq - 1,
                            )
                        ).one()
                        assert tuple(prior[:2]) == ("retryable_temp", "temp_blank")
                        assert len(prior.diagnostic_v3) == 206
                    return self.reply(
                        {"response": {"upload_url": f"https://upload.vk.com/image/{n}"}}
                    )
                if request.url.path.endswith("photos.saveWallPhoto"):
                    f.calls.append("save")
                    return self.reply({"response": [{"owner_id": -7, "id": 101}]})
                assert request.url.host == "upload.vk.com"
                f.calls.append("upload")
                await request.aread()
                mode = next(modes)
                return self.reply(
                    {
                        "photo": " " if mode == "blank" else "opaque",
                        "server": 1,
                        "hash": SECRET,
                    }
                )

            async def aclose(self):
                closed.append(self.number)

        def leaf_factory():
            nonlocal leaf_count
            n = leaf_count
            leaf_count += 1
            return Leaf(n)

        bound = runtime_vk.BoundVKTransport(
            7,
            SECRET,
            "distinct-wall",
            lambda: runtime._GatedTransport(gate, leaf_factory),
            lambda: True,
            blank_until=asyncio.get_running_loop().time() + 100,
            close_until=asyncio.get_running_loop().time() + 100,
        )
        wire = VKAdapter(Platform("vk", "7", "distinct-wall", SECRET, True), 30)
        publication = VKWorker(queue, wire, bound, f.read)
        if mode != "success":
            from datetime import timedelta

            original_reserve = queue.reserve
            original_now = queue._now

            async def reserve_then_cut(lease, request, previous):
                cut = (
                    request.stage == "temp"
                    and request.ordinal == 1
                    and request.number == 2
                )
                if cut and mode in ("margin_pre", "margin_final"):

                    async def near_deadline(conn):
                        if mode == "margin_final":
                            successor = (
                                await conn.execute(
                                    text(
                                        "SELECT count(*) FROM publication_f6.vk_intent WHERE stage='temp' AND ordinal=1 AND seq=2"
                                    )
                                )
                            ).scalar_one()
                            if not successor:
                                return await original_now(conn)
                        return lease.until - timedelta(seconds=18)

                    queue._now = near_deadline
                try:
                    ack = await original_reserve(lease, request, previous)
                    if cut and mode == "lose_ack":
                        assert type(ack) is Committed
                        raise RuntimeError("synthetic commit ACK loss")
                    return ack
                finally:
                    queue._now = original_now

            queue.reserve = reserve_then_cut

        try:
            with diag.collect(
                diag.Collector(f.e.target, f.due, occurrence, invocation)
            ):
                assert await publication.send_once(f.due) == "upload_unknown"
        finally:
            await bound.aclose()
        rows = (
            await f.sql(
                """SELECT stage,ordinal,seq,outcome,diagnostic_reason,diagnostic_v3
                FROM publication_f6.vk_intent ORDER BY ordinal,reserved_at"""
            )
        ).all()
        if mode == "lose_ack":
            assert f.calls == ["grant", "upload"]
            assert [tuple(x[:5]) for x in rows] == [
                ("temp", 1, 1, "retryable_temp", "temp_blank"),
                ("temp", 1, 2, "unknown", None),
            ]
            assert rows[1].diagnostic_v3 is None
        elif mode in ("margin_pre", "margin_final"):
            assert f.calls == ["grant", "upload"]
            assert [tuple(x[:5]) for x in rows] == [
                ("temp", 1, 1, "unknown", None),
            ]
            assert rows[0].diagnostic_v3 is None
        else:
            assert (
                f.calls
                == ["grant", "upload", "grant", "upload", "save"]
                + ["grant", "upload"] * 3
            )
            assert [tuple(x[:5]) for x in rows] == [
                ("temp", 1, 1, "retryable_temp", "temp_blank"),
                ("temp", 1, 2, "ok", "success"),
                ("save", 1, 1, "ok", "success"),
                ("temp", 2, 1, "retryable_temp", "temp_blank"),
                ("temp", 2, 2, "retryable_temp", "temp_blank"),
                ("temp", 2, 3, "retryable_temp", "temp_blank"),
            ]
            assert (
                await f.sql(
                    "SELECT state,dispatch_started,post_id FROM publication_f6.appointment"
                )
            ).one() == ("upload_unknown", False, None)
            assert (
                await f.sql("SELECT count(*) FROM publication_f6.vk_item WHERE saved")
            ).scalar_one() == 1
            assert len(closed) == len(set(closed))
        for row in rows:
            if row.diagnostic_reason == "temp_blank":
                raw = row.diagnostic_v3
                assert len(raw) == 206 and raw[0] == 5
                record = diag.decode_capsule(
                    raw, occurrence=occurrence, due=f.due, invocation=invocation
                ).records[1]
                assert (
                    record.association.ordinal == row.ordinal
                    and record.association.seq == row.seq
                )
                assert record.temp_v5.decision == 4 and SECRET.encode() not in raw
        assert not f.posts and not f.reads
        assert await queue.claim(f.due) is None

    asyncio.run(scenario(cluster, check))


def test_pg_v5_real_client_sigkill_transaction_boundaries(cluster):  # noqa: F811
    """Actual client process death before/after commit in disposable fixture."""
    import base64
    import json
    import sys

    child = r'''
import asyncio,base64,json,os,re,socket,sys
from datetime import datetime
from uuid import UUID
v=json.loads(sys.stdin.readline())
assert type(v['python_path']) is list and all(type(x) is str and os.path.isabs(x) for x in v['python_path'])
sys.path[:0]=v['python_path']
import asyncpg
h=v['host'];p=v['port']
assert type(p) is int and 1<=p<=65535 and (h=='127.0.0.1' or h.startswith('/tmp/') and '/..' not in h)
allowed=(h,p) if h=='127.0.0.1' else f'{h}/.s.PGSQL.{p}'
def guard(original):
 def connect(sock,address):
  if address!=allowed:raise RuntimeError('non-fixture socket blocked')
  return original(sock,address)
 return connect
socket.socket.connect=guard(socket.socket.connect)
socket.socket.connect_ex=guard(socket.socket.connect_ex)
async def run():
 c=await asyncpg.connect(host=h,port=p,user=v['role'],password=v['password'],database='vk_test',timeout=2)
 try:
  r=await c.fetchrow("SELECT current_user,session_user,current_database(),current_setting('server_version_num')::int,shobj_description(oid,'pg_database'),pg_backend_pid() FROM pg_database WHERE datname=current_database()")
  assert type(v['server_version_num']) is int and 160000<=v['server_version_num']<170000
  assert tuple(r[:3])==(v['role'],v['role'],'vk_test') and r[3]==v['server_version_num'] and r[4]==v['marker']
  t=c.transaction();await t.start()
  a=await c.execute("""UPDATE publication_f6.vk_intent SET finished_at=clock_timestamp(),outcome='retryable_temp',grant_outcome='ok',wire_started=true,diagnostic_reason='temp_blank',diagnostic_v3=$1 WHERE target=$2 AND due=$3 AND stage='temp' AND ordinal=1 AND seq=1 AND finished_at IS NULL""",base64.b64decode(v['raw'],validate=True),v['target'],datetime.fromisoformat(v['due']))
  b=await c.execute("""INSERT INTO publication_f6.vk_intent(target,due,stage,ordinal,seq,attempt,owner,epoch) VALUES($1,$2,'temp',1,2,$3,$4,$5)""",v['target'],datetime.fromisoformat(v['due']),UUID(v['attempt']),UUID(v['owner']),v['epoch'])
  assert a=='UPDATE 1' and b=='INSERT 0 1'
  if v['cut']=='COMMITTED':await t.commit()
  print(v['cut'],r[5],flush=True)
  await asyncio.sleep(3600)
 finally:await c.close()
asyncio.run(run())
'''

    async def check(f):
        engine = await restricted(f, "vk_temp_v5_cut_worker")
        occurrence, invocation = uuid4(), uuid4()
        queue = VKQueue(engine, f.evidence, diagnostic_scope=(occurrence, invocation))
        lease = await queue.claim(f.due)
        first = Intent(lease.attempt, "temp", 1)
        await queue.reserve(lease, first, None)
        raw = capsule(lease, occurrence, invocation)
        url = engine.url
        host = url.host or url.query["host"]
        port = url.port or int(url.query["port"])
        # Bind the child to the exact version actually observed on this
        # already authenticated PG16 fixture, not a stale moving-tag minor.
        server_version_num = (
            await f.sql("SELECT current_setting('server_version_num')::int")
        ).scalar_one()
        assert (
            type(server_version_num) in (int,) and 160000 <= server_version_num < 170000
        )
        for cut in ("PENDING", "COMMITTED"):
            config = dict(
                host=host,
                port=port,
                role=url.username,
                password=url.password,
                marker=cluster[1],
                server_version_num=server_version_num,
                raw=base64.b64encode(raw).decode(),
                target=lease.target,
                due=lease.due.isoformat(),
                attempt=str(lease.attempt.key),
                owner=str(lease.owner),
                epoch=lease.epoch,
                cut=cut,
                python_path=[
                    x for x in sys.path if type(x) in (str,) and Path(x).is_absolute()
                ],
            )
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                "-I",
                "-S",
                "-B",
                "-c",
                child,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                proc.stdin.write((json.dumps(config) + "\n").encode())
                await proc.stdin.drain()
                proc.stdin.close()
                line = (
                    (await asyncio.wait_for(proc.stdout.readline(), 10))
                    .decode()
                    .split()
                )
                assert len(line) == 2 and line[0] == cut and line[1].isdigit()
                pid = int(line[1])
                proc.kill()
                assert await asyncio.wait_for(proc.wait(), 5) == -9
                for _ in range(50):
                    if not (
                        await f.sql(
                            "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE pid=:pid)",
                            pid=pid,
                        )
                    ).scalar_one():
                        break
                    await asyncio.sleep(0.02)
                else:
                    pytest.fail("killed synthetic client backend not gone")
                rows = (
                    await f.sql(
                        "SELECT seq,outcome,diagnostic_reason FROM publication_f6.vk_intent ORDER BY seq"
                    )
                ).all()
                if cut == "PENDING":
                    assert rows == [(1, "unknown", None)]
                else:
                    assert rows == [
                        (1, "retryable_temp", "temp_blank"),
                        (2, "unknown", None),
                    ]
            finally:
                if proc.returncode is None:
                    proc.kill()
                    await proc.wait()
        assert not f.calls

    asyncio.run(scenario(cluster, check))
