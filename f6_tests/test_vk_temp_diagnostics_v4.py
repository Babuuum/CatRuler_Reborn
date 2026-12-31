"""Synthetic-only temp diagnostic coverage. No live VK or credentials."""

from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import UUID

import httpx
import pytest

from app.publication_queue import runtime, runtime_vk
from app.publication_queue import vk_diagnostics as diag

SECRET = "SYNTHETIC_405_PRIVATE_CANARY"
GRANT = "https://api.vk.ru/method/photos.getWallUploadServer"
URL = "https://photo.userapi.com/upload?private=" + SECRET


@pytest.fixture
def evidence():
    due = datetime(2026, 12, 24, tzinfo=UTC)
    collector = diag.Collector("private synthetic target", due, UUID(int=1))
    lease = SimpleNamespace(
        target=collector.target,
        due=due,
        attempt=SimpleNamespace(key=UUID(int=2)),
        owner=UUID(int=3),
        epoch=4,
    )
    with diag.collect(collector):
        yield lease, collector


def subset(lease, collector, ordinal=1, seq=1):
    return diag.intent_capsule(
        lease,
        "temp",
        ordinal,
        seq,
        occurrence=collector.occurrence,
        invocation=collector.run,
    )


async def composed(lease, collector, *, headers, body, same=True, status=405):
    calls = []
    urls = (URL, URL if same else URL + "2")
    grants = 0

    async def leaf(request):
        nonlocal grants
        calls.append(request.method)
        if request.url == GRANT:
            url = urls[grants]
            grants += 1
            return httpx.Response(200, json={"response": {"upload_url": url}})
        assert request.url == urls[grants - 1]
        assert request.headers["content-type"].startswith("multipart/form-data;")
        if grants == 1:
            return httpx.Response(200, json={"photo": "p", "server": 1, "hash": "h"})
        return httpx.Response(status, content=body, headers=headers)

    async def preflight():
        pass

    bound = runtime_vk.BoundVKTransport(
        71,
        SECRET,
        "wall-secret",
        lambda: runtime._GatedTransport(preflight, lambda: httpx.MockTransport(leaf)),
        lambda: True,
    )
    async with httpx.AsyncClient(
        transport=bound, trust_env=False, follow_redirects=False
    ) as client:
        for ordinal in (1, 2):
            with diag.operation(lease, diag.Op.GRANT, ordinal):
                reply = await client.post(
                    GRANT, data={"access_token": SECRET, "v": "5.199", "group_id": "71"}
                )
                assert reply.status_code == 200
            with diag.operation(lease, diag.Op.UPLOAD, ordinal):
                reply = await client.post(
                    urls[ordinal - 1],
                    files={"photo": (SECRET + ".jpg", b"synthetic", "image/jpeg")},
                )
                assert reply.status_code == (200 if ordinal == 1 else status)
    return calls


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "headers,body,allow,media,shape",
    [
        ([], b"", diag.AllowClass.ABSENT, diag.MediaClass.ABSENT, diag.BodyClass.EMPTY),
        (
            [("Allow", "GET, POST"), ("Content-Type", "application/problem+json")],
            b'{"hidden":"x"}',
            diag.AllowClass.POST_LISTED,
            diag.MediaClass.JSON,
            diag.BodyClass.JSON_LIKE,
        ),
        (
            [("Allow", "GET, post"), ("Content-Type", "text/html; charset=utf-8")],
            b" <html>hidden",
            diag.AllowClass.POST_NOT_LISTED,
            diag.MediaClass.HTML,
            diag.BodyClass.HTML_LIKE,
        ),
        (
            [("Allow", ""), ("Content-Type", "text/plain")],
            b"hidden",
            diag.AllowClass.EMPTY,
            diag.MediaClass.TEXT,
            diag.BodyClass.OTHER,
        ),
        (
            [
                ("Allow", "GET"),
                ("Allow", "POST"),
                ("Content-Type", "text/plain"),
                ("Content-Type", "text/html"),
            ],
            b"hidden",
            diag.AllowClass.MALFORMED,
            diag.MediaClass.MALFORMED,
            diag.BodyClass.OTHER,
        ),
        (
            [("Allow", "GET,,POST"), ("Content-Type", "not/mime/valid")],
            b"hidden",
            diag.AllowClass.MALFORMED,
            diag.MediaClass.MALFORMED,
            diag.BodyClass.OTHER,
        ),
        (
            [("Allow", SECRET * 20), ("Content-Type", SECRET * 20)],
            SECRET.encode(),
            diag.AllowClass.MALFORMED,
            diag.MediaClass.MALFORMED,
            diag.BodyClass.OTHER,
        ),
    ],
)
async def test_exact_v4_temp_http405(evidence, headers, body, allow, media, shape):
    lease, collector = evidence
    calls = await composed(lease, collector, headers=headers, body=body)
    assert calls == ["POST"] * 4
    first, second = (
        diag.decode_capsule(subset(lease, collector, ordinal)) for ordinal in (1, 2)
    )
    assert first.version == second.version == 4
    assert first.records[0].temp.relation is diag.URLRelation.FIRST
    assert second.records[0].temp.relation is diag.URLRelation.SAME
    assert second.records[0].temp.host is diag.UploadHost.USERAPI
    upload = second.records[1]
    summary = diag.temp_operator_summary(upload)
    assert (
        summary["http_reason"] == "METHOD_NOT_ALLOWED"
        and summary["request_method"] == "POST"
    )
    assert (
        summary["upstream_cause"] == "NOT_ESTABLISHED"
        and summary["allow"] == allow.name
    )
    assert SECRET not in repr(summary)
    assert upload.status == 405 and upload.temp.method is diag.RequestMethod.POST
    assert upload.temp.host is diag.UploadHost.USERAPI
    assert (upload.temp.allow, upload.temp.media, upload.temp.body) == (
        allow,
        media,
        shape,
    )
    raw = subset(lease, collector, 2)
    assert (
        len(raw) == 188 and SECRET.encode() not in raw and SECRET not in repr(collector)
    )
    stock = diag.StockScope(
        collector.occurrence,
        lease.due,
        lease.attempt.key,
        lease.owner,
        lease.epoch,
        "temp",
        2,
        1,
    )
    assert (
        diag.correlate_intent_capsule(raw, stock, invocation=collector.run)
        == second.records
    )
    assert diag.decode_capsule(diag.capsule(collector)).version == 3


@pytest.mark.asyncio
async def test_different_destination_advisory_and_fallback(evidence, monkeypatch):
    lease, collector = evidence
    assert (
        await composed(lease, collector, headers=[], body=b"", same=False)
        == ["POST"] * 4
    )
    raw = subset(lease, collector, 2)
    assert (
        diag.decode_capsule(raw).records[0].temp.relation is diag.URLRelation.DIFFERENT
    )
    encode = diag._encode

    def fail_v4(c, *, version):
        if version == 4:
            raise ValueError(SECRET)
        return encode(c, version=version)

    monkeypatch.setattr(diag, "_encode", fail_v4)
    fallback = subset(lease, collector, 2)
    assert len(fallback) == 176 and diag.decode_capsule(fallback).version == 3
    old = diag.temp_operator_summary(diag.decode_capsule(fallback).records[-1])
    assert (
        old["http_reason"] == "METHOD_NOT_ALLOWED"
        and old["request_method"] == "UNOBSERVED"
        and old["allow"] == "UNOBSERVED"
    )


@pytest.mark.asyncio
async def test_v4_strict_lengths_and_categories(evidence):
    lease, collector = evidence
    await composed(lease, collector, headers=[("Allow", "GET")], body=b"failure")
    raw = subset(lease, collector, 2)
    for index, value in (
        (0, 5),
        (45, 1),
        (88, 2),
        (159, 3),
        (111, 255),
        (112, 255),
        (113, 255),
        (114, 255),
        (115, 255),
        (116, 255),
        (157, 1),
        (158, 2),
    ):
        bad = bytearray(raw)
        bad[index] = value
        with pytest.raises(ValueError):
            diag.decode_capsule(bytes(bad))
    with pytest.raises(ValueError):
        diag.decode_capsule(raw[:-1])
    wrong = diag.StockScope(
        collector.occurrence,
        lease.due,
        lease.attempt.key,
        lease.owner,
        lease.epoch,
        "temp",
        1,
        1,
    )
    assert (
        diag.correlate_intent_capsule(raw, wrong, invocation=collector.run)
        == diag.ABSENT_NOT_OBSERVED
    )


@pytest.mark.asyncio
async def test_preleaf_and_body_failure_are_unobserved(evidence):
    lease, collector = evidence

    async def deny():
        raise runtime.RuntimeDeniedError()

    gated = runtime._GatedTransport(deny, lambda: pytest.fail("no leaf"))
    with diag.operation(lease, diag.Op.GRANT, 1):
        with pytest.raises(runtime.RuntimeDeniedError):
            await gated.handle_async_request(httpx.Request("POST", GRANT))
    assert diag.decode_capsule(subset(lease, collector)).version == 3
    assert collector.records[0].temp == diag.TempDetail()

    async def allow():
        pass

    gated = runtime._GatedTransport(
        allow,
        lambda: httpx.MockTransport(
            lambda req: httpx.Response(
                405, headers={"Content-Encoding": "gzip", "Allow": "GET"}, content=b""
            )
        ),
    )
    with diag.operation(lease, diag.Op.GRANT, 2):
        pass
    with diag.operation(lease, diag.Op.UPLOAD, 2):
        response = await gated.handle_async_request(httpx.Request("POST", URL))
        with pytest.raises(runtime_vk.VKRoleError):
            await runtime_vk._bounded_response(response)
    packet = diag.decode_capsule(subset(lease, collector, 2))
    upload = packet.records[1]
    assert upload.status == 405 and upload.temp.allow is diag.AllowClass.POST_NOT_LISTED
    assert upload.temp.body is diag.BodyClass.UNOBSERVED
    assert not upload.marks & diag.Mark.BODY_OK


def test_bound_max_memory_and_legacy_size(evidence):
    lease, collector = evidence
    for ordinal in range(1, 5):
        for seq in range(1, 4):
            with diag.operation(lease, diag.Op.GRANT, ordinal, seq):
                diag.mark(diag.Mark.DELEGATE | diag.Mark.INNER | diag.Mark.GRANT_ARMED)
                diag.headers(200)
                diag.temp_grant_armed(httpx.URL(URL + str(seq)))
            with diag.operation(lease, diag.Op.UPLOAD, ordinal, seq):
                pass
        with diag.operation(lease, diag.Op.SAVE, ordinal):
            pass
    with diag.operation(lease, diag.Op.WALL):
        pass
    with diag.operation(lease, diag.Op.VERIFY, known_post=2):
        pass
    assert len(collector.records) == diag.MAX_RECORDS == 30
    assert len(collector._grant_urls) == 12
    assert len(diag.capsule(collector)) == diag.MAX_CAPSULE and SECRET not in repr(
        collector
    )
    with diag.operation(lease, diag.Op.GRANT, 1):
        diag.temp_grant_armed(httpx.URL(URL))
    assert len(collector.records) == 30 and len(collector._grant_urls) == 12


def test_overbound_history_and_collection_cleanup():
    due = datetime(2026, 12, 24, tzinfo=UTC)
    collector = diag.Collector("private synthetic target", due, UUID(int=1))
    lease = SimpleNamespace(
        target=collector.target,
        due=due,
        attempt=SimpleNamespace(key=UUID(int=2)),
        owner=UUID(int=3),
        epoch=4,
    )
    with diag.collect(collector):
        for ordinal, url in enumerate((URL, URL + "x" * 9000, URL), 1):
            with diag.operation(lease, diag.Op.GRANT, ordinal):
                diag.mark(diag.Mark.DELEGATE | diag.Mark.INNER | diag.Mark.GRANT_ARMED)
                diag.headers(200)
                diag.temp_grant_armed(httpx.URL(url))
        assert [r.temp.relation for r in collector.records] == [
            diag.URLRelation.FIRST,
            diag.URLRelation.UNOBSERVED,
            diag.URLRelation.UNOBSERVED,
        ]
        assert len(collector._grant_urls) == 1
    assert not collector._grant_urls and not collector._grant_history_complete


# Actual PostgreSQL fixtures use the same existing no-DSN admission and socket
# isolation as inherited durability tests. No external provider is contacted.
from f6_tests.test_vk_durable import cluster  # noqa: E402,F401


def test_pg_restricted_exact_partial_405_and_sql_parity(
    cluster, monkeypatch  # noqa: F811
):
    import asyncio
    from uuid import uuid4

    from sqlalchemy import event, text
    from sqlalchemy.ext.asyncio import create_async_engine

    from app.core.services.posters.poster import Platform, VKAdapter
    from app.publication_queue.vk_queue import VKQueue, diagnostic_schema_ready
    from app.publication_queue.vk_worker import VKWorker
    from f6_tests.test_vk_durable import SECRET as WIRE_SECRET
    from f6_tests.test_vk_durable import scenario

    async def paired(f, richer):
        role = "vk_temp_v4_worker"
        password = uuid4().hex
        await f.sql(f"CREATE ROLE {role} LOGIN NOINHERIT PASSWORD '{password}'")
        worker = None
        try:
            for sql in (
                f"GRANT USAGE ON SCHEMA publication_f6 TO {role}",
                f"GRANT SELECT ON publication_f6.appointment,publication_f6.vk_run,publication_f6.vk_item,publication_f6.vk_intent,publication_f6.retired_control_valid TO {role}",
                f"GRANT UPDATE ON publication_f6.appointment,publication_f6.vk_item,publication_f6.vk_intent TO {role}",
                f"GRANT INSERT ON publication_f6.vk_run,publication_f6.vk_item,publication_f6.vk_intent,publication_f6.event,publication_f6.vk_verify_observation TO {role}",
                f"GRANT USAGE ON SEQUENCE publication_f6.event_seq_seq TO {role}",
                f"GRANT EXECUTE ON FUNCTION publication_f6.claim_policy_limit(text,integer,bigint,boolean,text,text) TO {role}",
            ):
                await f.sql(sql)
            worker = create_async_engine(
                f.engine.url.set(username=role, password=password),
                hide_parameters=True,
                connect_args={"timeout": 2},
            )
            async with worker.begin() as conn:
                assert (
                    await conn.execute(text("SELECT current_user,session_user"))
                ).one() == (role, role)
                assert await diagnostic_schema_ready(conn)
            statements = []

            def count_sql(_conn, _cursor, statement, _params, _context, _many):
                statements.append(statement)

            event.listen(worker.sync_engine, "before_cursor_execute", count_sql)
            occurrence, invocation = uuid4(), uuid4()
            queue = VKQueue(
                worker, f.evidence, diagnostic_scope=(occurrence, invocation)
            )

            async def gate():
                await f.unlocked()

            async def leaf(request):
                if request.url.host == "upload.vk.com" and f.calls.count("upload") == 1:
                    assert request.method == "POST"
                    f.calls.append("upload")
                    await f.unlocked()
                    f.unlocked_count += 1
                    return httpx.Response(
                        405,
                        headers={"Allow": "GET", "Content-Type": "text/plain"},
                        content=WIRE_SECRET.encode(),
                    )
                return await f.serve(request)

            bound = runtime_vk.BoundVKTransport(
                7,
                WIRE_SECRET,
                "distinct-wall",
                lambda: runtime._GatedTransport(
                    gate, lambda: httpx.MockTransport(leaf)
                ),
                lambda: True,
            )
            wire = VKAdapter(
                Platform("vk", "7", "distinct-wall", WIRE_SECRET, True), 30
            )
            publication = VKWorker(queue, wire, bound, f.read)
            original = diag._encode

            def historical_only(c, *, version):
                # This is the historical V3/V4 parity test: V5 is verified
                # independently in the current strict blank cohort.
                if version == 5 or (version == 4 and not richer):
                    raise ValueError("synthetic optional enrichment failure")
                return original(c, version=version)

            with monkeypatch.context() as patch:
                patch.setattr(diag, "_encode", historical_only)
                with diag.collect(
                    diag.Collector(f.e.target, f.due, occurrence, invocation)
                ):
                    assert await publication.send_once(f.due) == "upload_unknown"
            event.remove(worker.sync_engine, "before_cursor_execute", count_sql)
            assert f.calls == ["grant", "upload", "save", "grant", "upload"]
            assert not f.posts and not f.reads
            rows = (
                await f.sql(
                    "SELECT stage,ordinal,seq,outcome,grant_outcome,wire_started,diagnostic_reason,diagnostic_v3 FROM publication_f6.vk_intent ORDER BY ordinal,reserved_at"
                )
            ).all()
            assert [tuple(x[:-1]) for x in rows] == [
                ("temp", 1, 1, "ok", "ok", True, "success"),
                ("save", 1, 1, "ok", None, True, "success"),
                ("temp", 2, 1, "unknown", "ok", True, "ambiguous"),
            ]
            assert [diag.decode_capsule(x[-1]).version for x in rows] == (
                [4, 3, 4] if richer else [3, 3, 3]
            )
            packet = diag.decode_capsule(rows[-1][-1])
            assert packet.records[-1].status == 405
            if richer:
                assert packet.records[-1].temp.allow is diag.AllowClass.POST_NOT_LISTED
                assert packet.records[-1].temp.body is diag.BodyClass.OTHER
                assert packet.records[0].temp.relation is diag.URLRelation.DIFFERENT
            assert all(WIRE_SECRET.encode() not in x[-1] for x in rows)
            assert (
                await f.sql(
                    "SELECT state,dispatch_started,post_id,accepted_at FROM publication_f6.appointment"
                )
            ).one() == ("upload_unknown", False, None, None)
            assert (
                await f.sql("SELECT count(*) FROM publication_f6.vk_item WHERE saved")
            ).scalar_one() == 1
            assert (
                await f.sql("SELECT count(*) FROM publication_f6.vk_verify_observation")
            ).scalar_one() == 0
            assert await queue.claim(f.due) is None
            assert f.calls == ["grant", "upload", "save", "grant", "upload"]
            return tuple(statements)
        finally:
            if worker is not None:
                await worker.dispose()
            await f.sql(f"DROP OWNED BY {role}")
            await f.sql(f"DROP ROLE {role}")

    # Compare exact SQL text/ordering across two distinct stock-shaped fixtures.
    old, new = [], []

    async def a(f):
        old.append(await paired(f, False))

    async def b(f):
        new.append(await paired(f, True))

    asyncio.run(scenario(cluster, a))
    asyncio.run(scenario(cluster, b))
    assert old == new and old[0]


def test_pg_forward_temp_constraint_and_split_owner(cluster):  # noqa: F811
    import asyncio
    from pathlib import Path
    from uuid import uuid4

    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    from app.publication_queue.vk_queue import (
        VKQueue,
        diagnostic_catalog_sha,
    )
    from f6_tests.test_vk_durable import scenario

    async def check(f):
        schema = (
            Path("app/publication_queue/schema.sql")
            .read_text()
            .split("-- BEGIN VK TEMP DIAGNOSTICS V4")[0]
        )
        migration = Path("deploy/catruler-queue/vk-temp-diagnostics-v4.sql").read_text()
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

        async def projection():
            return [
                tuple(
                    (
                        await f.sql(
                            f"SELECT row_to_json(t)::text FROM publication_f6.{table} t ORDER BY row_to_json(t)::text"
                        )
                    ).scalars()
                )
                for table in (
                    "vk_intent",
                    "vk_item",
                    "event",
                    "vk_verify_observation",
                    "appointment",
                )
            ]

        before = await projection()
        assert all(
            diag.decode_capsule(x).version == 3
            for x in (
                await f.sql("SELECT diagnostic_v3 FROM publication_f6.vk_intent")
            ).scalars()
        )
        role = "vk_temp_v4_incumbent"
        password = uuid4().hex
        await f.sql(f"CREATE ROLE {role} LOGIN NOINHERIT PASSWORD '{password}'")
        incumbent = create_async_engine(
            f.engine.url.set(username=role, password=password),
            hide_parameters=True,
            connect_args={"timeout": 2},
        )
        try:
            for sql in (
                f"ALTER TABLE publication_f6.event OWNER TO {role}",
                f"ALTER TABLE publication_f6.vk_intent OWNER TO {role}",
                f"ALTER TABLE publication_f6.vk_verify_observation OWNER TO {role}",
                f"ALTER FUNCTION publication_f6.vk_seal() OWNER TO {role}",
                f"ALTER SCHEMA publication_f6 OWNER TO {role}",
            ):
                await f.sql(sql)
            async with f.engine.begin() as conn:
                assert (
                    await diagnostic_catalog_sha(conn)
                    == "b8a07de04f855a432affcd6d91f7c3d338397a0d115a5cb9389ce4656febb600"
                )

            async def apply(engine, expected_failure=None):
                async with engine.connect() as conn:
                    raw = (await conn.get_raw_connection()).driver_connection
                    if expected_failure:
                        with pytest.raises(Exception) as rejected:
                            try:
                                await raw.execute(migration)
                            finally:
                                if raw.is_in_transaction():
                                    await raw.execute("ROLLBACK")
                        assert rejected.value.sqlstate == expected_failure
                    else:
                        await raw.execute(migration)

            await apply(f.engine, "42501")
            async with incumbent.begin() as conn:
                assert (
                    await conn.execute(text("SELECT current_user,session_user"))
                ).one() == (role, role)
            await apply(incumbent)
            async with incumbent.begin() as conn:
                assert await diagnostic_catalog_sha(conn) == (
                    "f65323241e52ec2f9ec700c9ca45132d80db1c417895f23f4ef04d20c04adf5e"
                )
            assert await projection() == before
            await apply(incumbent, "23514")
            assert await projection() == before
        finally:
            await incumbent.dispose()
            await f.sql(f"REASSIGN OWNED BY {role} TO vk_owner")
            await f.sql(f"DROP OWNED BY {role}")
            await f.sql(f"DROP ROLE {role}")

    asyncio.run(scenario(cluster, check))
