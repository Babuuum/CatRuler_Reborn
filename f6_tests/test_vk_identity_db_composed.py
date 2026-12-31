"""T07/T10/T17: actual restricted PG queue + actual gated read, synthetic wire only."""

import asyncio
import hashlib
import json
import logging
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.services.posters.poster import Platform, VKAdapter
from app.publication_queue import runtime, runtime_vk
from app.publication_queue import vk_diagnostics as diag
from app.publication_queue.child_protocol import exit_code
from app.publication_queue.domain import Evidence
from app.publication_queue.vk_identity import IdentityPolicy
from app.publication_queue.vk_queue import (
    BlockedError,
    VKQueue,
    diagnostic_catalog_sha,
    diagnostic_schema_ready,
    identity_catalog_sha,
    identity_schema_ready,
)
from app.publication_queue.vk_worker import VKWorker
from f6_tests.test_vk_durable import PACK, REFS, SECRET, cluster, scenario  # noqa: F401
from f6_tests.test_vk_temp_blank_v5 import Stream

READ_REFS = {
    "exact": ((7, 1), (-8, 2), (7, 3), (-9, 4)),
    "remap": ((7, 501), (-8, 502), (7, 503), (-9, 504)),
    "one_match": ((7, 1), (-8, 502), (7, 503), (-9, 504)),
    "two_match": ((7, 1), (-8, 2), (7, 503), (-9, 504)),
    "three_match": ((7, 1), (-8, 2), (7, 3), (-9, 504)),
    "wrong_owner": ((8, 1), (-8, 2), (7, 3), (-9, 4)),
    "permuted": ((-8, 2), (7, 1), (7, 3), (-9, 4)),
    "duplicate": ((7, 1), (7, 1), (7, 3), (-9, 4)),
    "missing": ((7, 1), (-8, 2), (7, 3)),
    "commit_ack_lost": ((7, 1), (-8, 2), (7, 3), (-9, 504)),
}
INVALID_READS = {"malformed", "duplicate", "missing", "wrong_group", "wrong_post"}


@pytest.mark.parametrize("mode", [*READ_REFS, "malformed", "wrong_group", "wrong_post"])
def test_pg_identity_actual_worker(mode, cluster, caplog, capsys):  # noqa: F811
    caplog.set_level(logging.INFO, logger="app.publication_queue.vk_worker")
    invalid_read = mode in INVALID_READS

    async def check(f):
        role = "catruler_queue_worker"
        password = uuid4().hex
        await f.sql(f"CREATE ROLE {role} LOGIN NOINHERIT PASSWORD '{password}'")
        engine = create_async_engine(
            f.engine.url.set(username=role, password=password),
            hide_parameters=True,
            connect_args={"timeout": 2},
        )
        f.runtime_resources.append((role, engine))
        # Owned disposable fixture only: rebuild the exact old V5 schema, retain
        # its synthetic historical row, then apply the actual final upgrade.
        # The previous fresh-schema scenario has already authenticated its
        # disposable database/socket; never consume a caller DSN.
        root = Path(__file__).parents[1]
        old_schema = (
            (root / "app/publication_queue/schema.sql")
            .read_text()
            .split("-- BEGIN VK IDENTITY V1")[0]
        )
        migration = (
            root / "deploy/catruler-queue/vk-identity-ledger-v1.sql"
        ).read_bytes()
        assert (
            hashlib.sha256(migration).hexdigest()
            == "d2674f6444abc747fb74b2e03b9d5859502b5c930cf3c917ac27963a2f1488ac"
        )
        async with f.engine.begin() as conn:
            raw = await conn.get_raw_connection()
            await raw.driver_connection.execute(
                "DROP SCHEMA publication_f6 CASCADE;" + old_schema
            )
        await f.engine.dispose()
        await f.observer.dispose()
        await f.seed()
        # Distinct synthetic historical target; wall_group_id is unique.
        # Seed correction happens before the independently compared projection.
        async with f.engine.begin() as conn:
            await conn.execute(
                text(
                    "UPDATE publication_f6.target SET wall_group_id=6 WHERE name='one'"
                )
            )
            await conn.execute(
                text(
                    "UPDATE publication_f6.appointment SET wall_group_id=6 WHERE target='one'"
                )
            )

        async def projection():
            async with f.engine.begin() as conn:
                return (
                    (
                        await conn.execute(
                            text(
                                """SELECT
                        (SELECT jsonb_agg(to_jsonb(a) ORDER BY target,due) FROM publication_f6.appointment a)::text,
                        (SELECT jsonb_agg(to_jsonb(t) ORDER BY name) FROM publication_f6.target t)::text,
                        (SELECT jsonb_agg(to_jsonb(p) ORDER BY account) FROM publication_f6.free_policy p)::text,
                        (SELECT jsonb_agg(to_jsonb(e) ORDER BY seq) FROM publication_f6.event e)::text,
                        (SELECT count(*) FROM publication_f6.vk_intent),
                        (SELECT last_value FROM publication_f6.event_seq_seq),
                        (SELECT is_called FROM publication_f6.event_seq_seq)
                    """
                            )
                        )
                    ).one(),
                    await diagnostic_catalog_sha(conn),
                    (
                        await conn.execute(
                            text(
                                "SELECT to_regclass('publication_f6.vk_identity_policy') IS NULL"
                            )
                        )
                    ).scalar_one(),
                )

        before = await projection()
        assert before[1:] == (
            "9b8aaff2e73bcf032e9c9f4302500a14e26fc6bb75df6c183a317287eed0d4cf",
            True,
        )
        if mode == "exact":
            marker = (
                b"-- Prove exact normalized post-migration definitions before commit."
            )
            assert migration.count(marker) == 1
            wrong = migration.replace(
                marker,
                b"ALTER TABLE publication_f6.vk_identity_policy ADD COLUMN synthetic_fixture_only integer;\n"
                + marker,
            )
            async with f.engine.connect() as conn:
                raw = await conn.get_raw_connection()
                try:
                    with pytest.raises(Exception) as rejected:
                        await raw.driver_connection.execute(wrong.decode())
                    assert getattr(rejected.value, "sqlstate", None) == "23514"
                    assert "VK identity post-migration catalog drift" in str(
                        rejected.value
                    )
                finally:
                    await raw.driver_connection.execute("ROLLBACK")
            assert await projection() == before
        async with f.engine.connect() as conn:
            raw = await conn.get_raw_connection()
            await raw.driver_connection.execute(migration.decode())
        after = await projection()
        assert after[0] == before[0]
        assert after[1:] == (
            "4e2c471a7b6fceb6bd1b320dbb756bdec691f5a8b8a1ad75fb8cb9cdc403dbdd",
            False,
        )
        async with f.engine.begin() as conn:
            assert (
                await identity_catalog_sha(conn)
                == "9962c8f17fc8f8fec54b58b15b3a26415ed9cb76d623e127cc29085e9a136a78"
            )
        grants = (
            f"GRANT USAGE ON SCHEMA publication_f6 TO {role}",
            f"GRANT SELECT ON publication_f6.appointment,publication_f6.vk_run,publication_f6.vk_item,publication_f6.vk_intent,publication_f6.retired_control_valid,publication_f6.target,publication_f6.runtime_arm,publication_f6.event TO {role}",
            f"GRANT UPDATE ON publication_f6.appointment,publication_f6.vk_item,publication_f6.vk_intent TO {role}",
            f"GRANT INSERT ON publication_f6.vk_run,publication_f6.vk_item,publication_f6.vk_intent,publication_f6.event,publication_f6.vk_verify_observation TO {role}",
            f"GRANT USAGE ON SEQUENCE publication_f6.event_seq_seq TO {role}",
            f"GRANT EXECUTE ON FUNCTION publication_f6.claim_policy_limit(text,integer,bigint,boolean,text,text) TO {role}",
        )
        for statement in grants:
            await f.sql(statement)
        async with engine.begin() as conn:
            assert (
                await conn.execute(text("SELECT current_user,session_user"))
            ).one() == (role, role)
            assert await diagnostic_schema_ready(conn)
            assert await identity_schema_ready(conn)
        occurrence, invocation = uuid4(), uuid4()
        policy = IdentityPolicy(
            occurrence, "a" * 64, "b" * 40, "c" * 40, "sha256:" + "d" * 64
        )
        due = (
            await f.sql("SELECT clock_timestamp()+interval '3 seconds'")
        ).scalar_one()
        end = due + timedelta(minutes=5)
        async with f.engine.begin() as conn:

            async def sql(stmt, **params):
                return await conn.execute(text(stmt), params)

            await sql(
                "INSERT INTO publication_f6.target VALUES ('identity',1,false,true,true,true,'test','model',7)"
            )
            await sql(
                """INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline)
                VALUES ('identity',:due,:due,:end)""",
                due=due,
                end=end,
            )
            await sql(
                """INSERT INTO publication_f6.runtime_arm(target,due,plan_hash,enabled)
                VALUES ('identity',:due,:plan,true)""",
                due=due,
                plan=policy.plan_hash,
            )
            await sql(
                """INSERT INTO publication_f6.expiry_scope(target,due,prepare_at,deadline,plan_hash,epoch,occurrence)
                VALUES ('identity',:due,:due,:end,:plan,1,:occurrence)""",
                due=due,
                end=end,
                plan=policy.plan_hash,
                occurrence=occurrence,
            )
            await sql(
                """INSERT INTO publication_f6.vk_identity_policy(target,due,plan_hash,occurrence,policy_version,source_sha,source_tree,installed_oci)
                VALUES ('identity',:due,:plan_hash,:occurrence,:policy_version,:source_sha,:source_tree,:installed_oci)""",
                due=due,
                **policy.parameters(),
            )
        await f.sql(
            """UPDATE publication_f6.appointment SET state='ready',epoch=1,wall_group_id=7,
                prepare_started=true,caption=:caption,frames=:frames,frame_hashes=:hashes
                WHERE target='identity'""",
            caption=PACK.caption,
            frames=list(PACK.frames),
            hashes=list(PACK.hashes()),
        )
        while (await f.sql("SELECT clock_timestamp()")).scalar_one() < due:
            await asyncio.sleep(0.1)

        async def evidence():
            return Evidence("identity", 1, "test", "model", end, True, True, 7)

        closed = []
        wire_reservations = []
        read_starts = []

        class Leaf(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request):
                if request.url.path == "/method/wall.getById":
                    assert request.method == "POST"
                    await f.unlocked()
                    f.reads.append((request.method, str(request.url)))
                    start = (
                        await f.sql(
                            """SELECT l.phase,l.status,l.invocation,l.occurrence,l.plan_hash,l.source_sha,l.source_tree,l.installed_oci,
                        l.group_id,l.known_post,l.reader_role::text,l.started_at,l.accepted_at,l.wall_finished_at,l.wall_reserved_at,
                        (l.attempt,l.owner,l.epoch)=(r.attempt,r.owner,r.epoch),a.state,a.post_id,
                        (l.accepted_at,l.wall_finished_at,l.wall_reserved_at)=(a.accepted_at,w.finished_at,w.reserved_at)
                        FROM publication_f6.vk_identity_read_lifecycle l
                        JOIN publication_f6.vk_run r USING(target,due)
                        JOIN publication_f6.appointment a USING(target,due)
                        JOIN publication_f6.vk_intent w ON (w.target,w.due,w.stage,w.ordinal,w.seq)=(l.target,l.due,'wall',0,1)
                        WHERE l.target='identity'"""
                        )
                    ).one()
                    assert tuple(start[:11]) == (
                        "START",
                        "started",
                        invocation,
                        occurrence,
                        policy.plan_hash,
                        policy.source_sha,
                        policy.source_tree,
                        policy.installed_oci,
                        7,
                        91,
                        role,
                    )
                    assert (
                        start.wall_reserved_at
                        <= start.wall_finished_at
                        == start.accepted_at
                        <= start.started_at
                    )
                    assert tuple(start[15:]) == (True, "accepted", 91, True)
                    read_starts.append(start.started_at)
                    date = (
                        await f.sql(
                            """SELECT floor(extract(epoch FROM reserved_at))::bigint
                        FROM publication_f6.vk_intent WHERE target='identity' AND stage='wall'"""
                        )
                    ).scalar_one()
                    observed = READ_REFS.get(mode, READ_REFS["exact"])
                    items = [
                        dict(
                            owner_id=-8 if mode == "wrong_group" else -7,
                            id=92 if mode == "wrong_post" else 91,
                            date=date,
                            text=(
                                PACK.caption if mode != "malformed" else "wrong caption"
                            ),
                            attachments=[
                                dict(type="photo", photo=dict(owner_id=owner, id=photo))
                                for owner, photo in observed
                            ],
                        )
                    ]
                    # Reproduce the actual v5.199 envelope on the exact/remap
                    # end-to-end paths without letting metadata affect identity.
                    response = (
                        dict(items=items, feed_session_id="synthetic", reaction_sets=[])
                        if mode in ("exact", "remap")
                        else items
                    )
                    body = json.dumps({"response": response}).encode()
                    return httpx.Response(
                        200,
                        headers={"content-length": str(len(body))},
                        stream=Stream(body),
                    )
                method = request.url.path.split("/")[-1]
                if method == "photos.getWallUploadServer":
                    expected = (
                        "temp",
                        f.calls.count("grant") + 1,
                        1,
                        "uploading",
                        False,
                    )
                elif request.url.host == "upload.vk.com":
                    expected = (
                        "temp",
                        f.calls.count("upload") + 1,
                        1,
                        "uploading",
                        False,
                    )
                elif method == "photos.saveWallPhoto":
                    expected = (
                        "save",
                        f.calls.count("save") + 1,
                        1,
                        "uploading",
                        False,
                    )
                else:
                    assert method == "wall.post"
                    expected = ("wall", 0, 1, "intent", True)
                reserved = (
                    await f.sql(
                        """SELECT i.stage,i.ordinal,i.seq,a.state,a.dispatch_started,i.outcome,i.wire_started,
                    (i.attempt,i.owner,i.epoch)=(r.attempt,r.owner,r.epoch),i.reserved_at
                    FROM publication_f6.vk_intent i JOIN publication_f6.vk_run r USING(target,due)
                    JOIN publication_f6.appointment a USING(target,due)
                    WHERE i.target='identity' AND i.finished_at IS NULL"""
                    )
                ).one()
                assert tuple(reserved[:8]) == (*expected, "unknown", None, True)
                assert due <= reserved.reserved_at
                wire_reservations.append(expected[:3])
                if request.url.host == "upload.vk.com":
                    assert request.headers.get("content-type", "").startswith(
                        "multipart/form-data;"
                    )
                    assert await request.aread()
                response = await f.serve(request)
                return httpx.Response(
                    response.status_code,
                    headers=response.headers,
                    stream=Stream(response.content),
                )

            async def aclose(self):
                closed.append(True)

        async def gate():
            return None

        def factory():
            return runtime._GatedTransport(gate, Leaf)

        stop = asyncio.get_running_loop().time() + 100
        queue = VKQueue(
            engine,
            evidence,
            diagnostic_scope=(occurrence, invocation),
            identity_policy=policy,
            identity_close_until=stop,
            observation_until=stop,
        )
        # Stock requires distinct photo and community credentials. All are
        # synthetic canaries; do not make a mock bypass this real gate.
        wall_secret = "SYNTHETIC_distinct_wall"
        bound = runtime_vk.BoundVKTransport(
            7,
            SECRET,
            wall_secret,
            factory,
            lambda: True,
            blank_until=stop,
            close_until=stop,
        )
        wire = VKAdapter(Platform("vk", "7", wall_secret, SECRET, True), 30)
        read = runtime_vk.WallRead(
            7, SECRET, factory, clock=lambda: 0, current=lambda: True
        )
        worker = VKWorker(queue, wire, bound, read)

        async def lose_commit_ack(*args):
            assert await record_identity(*args) == "confirmed_unverified"
            raise TimeoutError

        if mode == "commit_ack_lost":
            record_identity = queue.record_identity
            queue.record_identity = lose_commit_ack
        with diag.collect(diag.Collector("identity", due, occurrence, invocation)):
            result = await worker.send_once(due)
        assert f.calls == ["grant", "upload", "save"] * 4 + ["wall"]
        assert f.reads == [("POST", "https://api.vk.com/method/wall.getById")]
        assert closed
        expected = (
            "confirmed"
            if mode == "exact"
            else (
                "accepted_unverified"
                if invalid_read or mode == "commit_ack_lost"
                else "confirmed_unverified"
            )
        )
        assert result == expected
        assert exit_code("run-once", result) == (0 if mode == "exact" else 1)
        assert wire_reservations == [
            item
            for n in range(1, 5)
            for item in (("temp", n, 1), ("temp", n, 1), ("save", n, 1))
        ] + [("wall", 0, 1)]
        assert len(read_starts) == 1
        intents = (
            await f.sql(
                """SELECT stage,ordinal,seq,attempt,owner,epoch,reserved_at,finished_at,outcome,wire_started,post_id,diagnostic_reason,diagnostic_v3
        FROM publication_f6.vk_intent WHERE target='identity' ORDER BY reserved_at,stage,ordinal"""
            )
        ).all()
        assert len(intents) == 9
        expected_intents = {
            (stage, n, 1) for n in range(1, 5) for stage in ("temp", "save")
        } | {("wall", 0, 1)}
        assert {(r.stage, r.ordinal, r.seq) for r in intents} == expected_intents
        captured_marks = diag.Mark.INNER | diag.Mark.BODY_OK | diag.Mark.CLOSE_OK
        for i in intents:
            assert due <= i.reserved_at <= i.finished_at <= read_starts[0]
            assert (i.outcome, i.wire_started, i.post_id, i.diagnostic_reason) == (
                "ok",
                True,
                91 if i.stage == "wall" else None,
                "success",
            )
            stock = diag.StockScope(
                occurrence,
                due,
                UUID(str(i.attempt)),
                UUID(str(i.owner)),
                i.epoch,
                i.stage,
                i.ordinal,
                i.seq,
            )
            observed = diag.correlate_intent_capsule(
                i.diagnostic_v3, stock, invocation=invocation
            )
            assert isinstance(observed, tuple)
            assert (
                tuple(r.association.op for r in observed)
                == {
                    "temp": (diag.Op.GRANT, diag.Op.UPLOAD),
                    "save": (diag.Op.SAVE,),
                    "wall": (diag.Op.WALL,),
                }[i.stage]
            )
            for record in observed:
                assert record.status == 200 and record.failure is diag.Failure.NONE
                assert record.marks & captured_marks == captured_marks
                assert not record.marks & (diag.Mark.MATCH | diag.Mark.CONFIRMED)
            assert (
                SECRET.encode() not in i.diagnostic_v3
                and PACK.caption.encode() not in i.diagnostic_v3
            )
        saved = (
            await f.sql(
                "SELECT ordinal,saved,photo_owner,photo_id,frame_hash FROM publication_f6.vk_item WHERE target='identity' ORDER BY ordinal"
            )
        ).all()
        assert [tuple(x) for x in saved] == [
            (n, True, r.owner, r.photo, h)
            for n, (r, h) in enumerate(zip(REFS, PACK.hashes(), strict=True), 1)
        ]
        emitted = (
            await f.sql(
                "SELECT kind,at FROM publication_f6.event WHERE target='identity' ORDER BY seq"
            )
        ).all()
        assert [x.kind for x in emitted] == [
            "uploading",
            "intent",
            "transport_started",
            "accepted",
        ] + ([] if invalid_read else ["confirmed"])
        assert [x.at for x in emitted] == sorted(x.at for x in emitted)
        marker_records = [
            r for r in caplog.records if r.name == "app.publication_queue.vk_worker"
        ]
        terminal_marker = (
            "record_unobserved" if mode == "commit_ack_lost" else "terminal_recorded"
        )
        assert [r.getMessage() for r in marker_records] == [
            f"vk_identity_start_acknowledged invocation={invocation}",
            f"vk_identity_{terminal_marker} invocation={invocation}",
        ]
        assert all(r.levelno == logging.INFO for r in marker_records)
        marker_text = caplog.text + repr(capsys.readouterr())
        assert all(
            x not in marker_text
            for x in (
                SECRET,
                wall_secret,
                PACK.caption,
                "https://upload.vk.com/image/",
                "access_token",
            )
        )
        row = (
            await f.sql(
                """SELECT a.state,o.publication_status,o.content_status,o.reason,o.observed_refs,o.expected_ref_digest,o.proof_bits
            FROM publication_f6.appointment a JOIN publication_f6.vk_identity_observation o USING(target,due)
            WHERE a.target='identity'"""
            )
        ).one()
        expected_digest = hashlib.sha256(
            b"".join(
                v.to_bytes(8, "big", signed=True)
                for ref in REFS
                for v in (ref.owner, ref.photo)
            )
        ).digest()
        assert row.expected_ref_digest == expected_digest and row.proof_bits == 15
        lifecycle = (
            await f.sql(
                """SELECT phase,status,invocation,at FROM publication_f6.vk_identity_read_lifecycle
            WHERE target='identity' ORDER BY at,phase"""
            )
        ).all()
        assert len(lifecycle) == 2 and lifecycle[0][:3] == (
            "START",
            "started",
            invocation,
        )
        assert lifecycle[1][:3] == (
            "TERMINAL",
            "recorded_unverified" if invalid_read else "recorded_confirmed",
            invocation,
        )
        assert lifecycle[0].at <= lifecycle[1].at
        timing = (
            await f.sql(
                """SELECT o.wall_reserved_at,o.wall_finished_at,o.accepted_at,o.read_started_at,o.read_finished_at,o.read_elapsed_ms,o.observed_at,
        o.occurrence,o.invocation,o.known_post,o.plan_hash,o.source_sha,o.source_tree,o.installed_oci,
        (o.attempt,o.owner,o.epoch)=(r.attempt,r.owner,r.epoch), o.provider_post_date
        FROM publication_f6.vk_identity_observation o JOIN publication_f6.vk_run r USING(target,due) WHERE o.target='identity'"""
            )
        ).one()
        assert (
            timing.wall_reserved_at
            <= timing.wall_finished_at
            == timing.accepted_at
            <= lifecycle[0].at
            == read_starts[0]
            <= timing.read_started_at
            <= timing.read_finished_at
            <= timing.observed_at
            == lifecycle[1].at
        )
        assert 0 <= timing.read_elapsed_ms <= 15000
        assert (
            abs(
                (timing.read_finished_at - timing.read_started_at).total_seconds()
                * 1000
                - timing.read_elapsed_ms
            )
            <= 1000
        )
        assert tuple(timing[7:15]) == (
            occurrence,
            invocation,
            91,
            policy.plan_hash,
            policy.source_sha,
            policy.source_tree,
            policy.installed_oci,
            True,
        )
        assert timing.provider_post_date == (
            None if invalid_read else int(timing.wall_reserved_at.timestamp())
        )
        if invalid_read:
            assert tuple(row[:4]) == (
                "accepted",
                "unverified",
                "unverified",
                "unverified_read",
            )
            assert row.observed_refs is None
            assert await worker.verify_known(due, "identity") == "accepted_unverified"
            snap = await queue.known(due)
            with pytest.raises(BlockedError):
                await queue.known(due, confirm=snap)
        else:
            assert tuple(row[:4]) == (
                "confirmed",
                "confirmed",
                "exact_ref_match" if mode == "exact" else "unverified",
                "exact_refs" if mode == "exact" else "refs_differ",
            )
            assert row.observed_refs == [v for r in READ_REFS[mode] for v in r]
            assert await worker.verify_known(due, "identity") == "no_known_receipt"
            assert await worker.send_once(due) == "idle"
        events = (
            (
                await f.sql(
                    "SELECT diagnostic_v3 FROM publication_f6.event WHERE target='identity' AND kind='confirmed'"
                )
            )
            .scalars()
            .all()
        )
        assert events == ([] if invalid_read else [None])
        proof_spec = SimpleNamespace(
            target="identity",
            due=due,
            prepare_at=due,
            deadline=end,
            epoch=1,
            group=7,
            occurrence=occurrence,
            source=policy.source_sha,
            identity_source_tree=policy.source_tree,
            image=policy.installed_oci,
            identity_policy_version=1,
            plan_hash=lambda: policy.plan_hash,
        )
        restarted = runtime.Runtime(proof_spec, engine, None, None)
        async with restarted.engine.begin() as conn:
            assert (
                await conn.execute(text("SELECT current_user,session_user"))
            ).one() == (role, role)
        # Admission is exercised separately. Use the actual scoped proof query
        # against the durable rows from the worker above.
        with patch.object(restarted, "_preflight", new_callable=AsyncMock) as admit:
            if mode == "commit_ack_lost":
                with patch.object(
                    type(engine), "begin", autospec=True, side_effect=TimeoutError
                ) as timed_out:
                    assert await restarted.publication_proof() == "not_admitted"
                    timed_out.assert_called_once_with(engine)
            proof = await restarted.publication_proof()
            assert proof == (
                "confirmed"
                if mode == "exact"
                else ("not_admitted" if invalid_read else "confirmed_unverified")
            )
            assert exit_code("publication-proof", proof) == (
                0 if mode == "exact" else 1
            )
            proof_spec.occurrence = uuid4()
            assert await restarted.publication_proof() == "not_admitted"
            admit.assert_awaited_with(enforce_window=False)
        assert (
            await f.sql(
                "SELECT count(*) FROM publication_f6.vk_verify_observation WHERE target='identity'"
            )
        ).scalar_one() == 0
        assert f.calls == ["grant", "upload", "save"] * 4 + ["wall"]
        assert len(f.reads) == 1

        # Observe the actual runtime's new-policy predecessor gate against a
        # separately materialized future synthetic roster. No generation/VK.
        from f6_tests.test_queue_supervisor import plans

        fresh, _ = plans((await f.sql("SELECT clock_timestamp()")).scalar_one(), role)
        successor = replace(
            fresh.control,
            target="identity",
            group=7,
            identity_policy_version=1,
            identity_source_tree=policy.source_tree,
        )
        sp = successor.identity_policy()
        async with f.engine.begin() as conn:
            args = dict(
                target=successor.target,
                due=successor.due,
                prep=successor.prepare_at,
                end=successor.deadline,
                previous=due,
                epoch=successor.epoch,
                **sp.parameters(),
            )
            for statement in (
                "INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,predecessor) VALUES (:target,:due,:prep,:end,:previous)",
                "INSERT INTO publication_f6.runtime_arm(target,due,plan_hash,enabled) VALUES (:target,:due,:plan_hash,true)",
                "INSERT INTO publication_f6.expiry_scope(target,due,prepare_at,deadline,plan_hash,epoch,occurrence) VALUES (:target,:due,:prep,:end,:plan_hash,:epoch,:occurrence)",
                "INSERT INTO publication_f6.vk_identity_policy(target,due,plan_hash,occurrence,policy_version,source_sha,source_tree,installed_oci) VALUES (:target,:due,:plan_hash,:occurrence,:policy_version,:source_sha,:source_tree,:installed_oci)",
            ):
                await conn.execute(text(statement), args)
        candidate = runtime.Runtime(successor, engine, None, None)
        async with engine.begin() as conn:
            # Publication presence alone is insufficient for a new strict slot.
            if mode != "exact":
                with pytest.raises(runtime.RuntimeDeniedError):
                    await candidate._identity_preflight(
                        conn, successor, validate_catalog=True
                    )
            else:
                await candidate._identity_preflight(
                    conn, successor, validate_catalog=True
                )
        assert (
            await f.sql(
                "SELECT state FROM publication_f6.appointment WHERE target='identity' AND due=:due",
                due=successor.due,
            )
        ).scalar_one() == "pending"
        assert f.calls.count("wall") == 1 and len(f.reads) == 1

    asyncio.run(scenario(cluster, check))


def test_pg_identity_actual_materialize(cluster):  # noqa: F811
    """Fresh approved plan is immutable; installed migration does not upgrade old plans."""
    from app.publication_queue.runtime import RuntimeDeniedError
    from f6_tests.test_queue_supervisor import ACCOUNT, plans
    from tools.catruler_queue_install import Plan, materialize

    async def check(f):
        _, marker = cluster
        role = "catruler_queue_worker"
        await f.sql(f"CREATE ROLE {role} NOLOGIN NOINHERIT")
        try:
            await f.sql(f"GRANT USAGE ON SCHEMA publication_f6 TO {role}")
            await f.sql(
                f"GRANT SELECT ON publication_f6.retired_control,publication_f6.retired_control_valid TO {role}"
            )
            await f.sql(
                f"GRANT EXECUTE ON FUNCTION publication_f6.claim_policy_limit(text,integer,bigint,boolean,text,text) TO {role}"
            )
            await f.sql(
                "INSERT INTO publication_f6.free_policy VALUES (:account,10)",
                account=ACCOUNT,
            )
            for name, group in (("new_identity", 8), ("legacy_identity", 9)):
                await f.sql(
                    "INSERT INTO publication_f6.target VALUES (:name,1,false,true,true,true,:account,'cf_flux_klein',:group)",
                    name=name,
                    account=ACCOUNT,
                    group=group,
                )
            now = (await f.sql("SELECT clock_timestamp()")).scalar_one()
            base, _ = plans(now, role)
            fresh = replace(
                base.control,
                target="new_identity",
                group=8,
                identity_policy_version=1,
                identity_source_tree="d" * 40,
            )
            legacy = replace(
                base.control, target="legacy_identity", group=9, occurrence=uuid4()
            )
            admin = dict(database="vk_test", role="vk_owner", marker=marker)
            assert (
                await materialize(f.engine, admin, Plan(legacy, ())) == "materialized"
            )
            assert await materialize(f.engine, admin, Plan(fresh, ())) == "materialized"
            assert (
                await materialize(f.engine, admin, Plan(fresh, ()))
                == "already_materialized"
            )
            assert (
                await materialize(f.engine, admin, Plan(legacy, ()))
                == "already_materialized"
            )

            async def exact_rows():
                return (
                    await f.sql(
                        """SELECT target,occurrence,plan_hash,policy_version,source_sha,source_tree,installed_oci
                FROM publication_f6.vk_identity_policy ORDER BY target"""
                    )
                ).all()

            expected = [
                (
                    fresh.target,
                    fresh.occurrence,
                    fresh.plan_hash(),
                    1,
                    fresh.source,
                    fresh.identity_source_tree,
                    fresh.image,
                )
            ]
            assert await exact_rows() == expected
            legacy_upgrade = replace(
                legacy,
                identity_policy_version=1,
                identity_source_tree=fresh.identity_source_tree,
            )
            for changed in (
                legacy_upgrade,
                replace(fresh, identity_source_tree="e" * 40),
                replace(fresh, identity_policy_version=None, identity_source_tree=None),
            ):
                with pytest.raises(RuntimeDeniedError):
                    await materialize(f.engine, admin, Plan(changed, ()))
                assert await exact_rows() == expected
            assert (
                await f.sql(
                    "SELECT count(*) FROM publication_f6.runtime_arm WHERE target IN ('new_identity','legacy_identity')"
                )
            ).scalar_one() == 2
            assert (
                await f.sql(
                    "SELECT count(*) FROM publication_f6.vk_identity_read_lifecycle"
                )
            ).scalar_one() == 0
            assert f.calls == []
        finally:
            await f.sql(f"DROP OWNED BY {role}")
            await f.sql(f"DROP ROLE {role}")

    asyncio.run(scenario(cluster, check))
