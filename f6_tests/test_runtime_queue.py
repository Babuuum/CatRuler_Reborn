"""Real PG and actual composed generation/VK routes. No external socket."""

import asyncio
import gzip
import os
import socket
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from urllib.parse import parse_qs
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from app.publication_queue.photo_grant_candidate import Active, Directory, Scope
from app.publication_queue.prep_worker import DirectFreeAuthority
from app.publication_queue.runtime import (
    DeploymentProof,
    ProviderRole,
    RoleBindings,
    Runtime,
    RuntimeSpec,
)
from app.publication_queue.runtime_vk import (
    CandidatePhoto,
    PhotoRole,
    RoleSecret,
    VKPhotoVerifier,
)
from app.services.catruler_workers_free import DailyWorkersFreePolicy
from f6_tests.test_caption_body_v3 import PAYLOAD, SENTINEL, Raw
from f6_tests.test_generation_adapter import ACCOUNT, TOKEN
from f6_tests.test_generation_adapter import runtime_response as response
from f6_tests.test_vk_durable import cluster, scenario  # noqa: F401
from tools.catruler_queue_run import execute, parse, read_spec

PHOTO = "vk1.a.synthetic-photo-role"
WALL = "vk1.a.synthetic-wall-role"
READER = "vk1.a.synthetic-reader-role"
RESOLVER = "fixtures.runtime:admitted"


def candidate(tmp_path, verify):
    tmp_path.chmod(0o700)
    path = tmp_path / "token.txt"
    path.write_text(PHOTO + "\n")
    path.chmod(0o600)
    anchor = tmp_path.stat()
    directory = Directory(
        lambda: os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW),
        anchor.st_uid,
        anchor.st_dev,
        anchor.st_ino,
    )
    return path, CandidatePhoto(
        directory,
        Scope("42", 7, str(uuid4()), "photo"),
        "photo",
        verify,
        clock=lambda: 100,
    )


@pytest.mark.parametrize(
    "kind", ["mode", "link", "hardlink", "size", "extra", "dir_mode", "owner"]
)
def test_candidate_rejects_bad_file(tmp_path, kind):
    verify = AsyncMock()
    path, tracker = candidate(tmp_path, verify)
    if kind == "mode":
        path.chmod(0o644)
    elif kind == "link":
        original = path.with_name("other")
        path.rename(original)
        path.symlink_to(original)
    elif kind == "hardlink":
        os.link(path, path.with_name("other"))
    elif kind == "size":
        path.write_text("a" * 1027)
    elif kind == "extra":
        path.write_text(PHOTO + "\n" + WALL)
    elif kind == "owner":
        tracker.directory = replace(tracker.directory, uid=tracker.directory.uid + 1)
    else:
        tmp_path.chmod(0o755)
    assert (
        asyncio.run(
            tracker.resolve(Active.ABSENT, operation_deadline=200, initial=True)
        )
        is None
    )
    verify.assert_not_awaited()


@pytest.mark.parametrize(
    "result", ["replace", "scope", "unavailable", "unknown", "good"]
)
def test_candidate_pins_verified_snapshot_once(tmp_path, result):
    count = 0

    async def verify(scope, secret):
        nonlocal count
        count += 1
        assert secret == PHOTO
        if result == "replace":
            new = path.with_name("new")
            new.write_text("candidate-replacement")
            new.chmod(0o600)
            new.replace(path)
        if result == "scope":
            return replace(scope, account="43")
        if result == "unavailable":
            raise TimeoutError("SYNTHETIC-token")
        return scope

    path, tracker = candidate(tmp_path, verify)

    async def run():
        state = Active.UNKNOWN if result == "unknown" else Active.ABSENT
        first = await tracker.resolve(state, operation_deadline=300, initial=True)
        if result != "good":
            assert first is None
            return
        assert first.still_current()
        assert await tracker.resolve(Active.GOOD, operation_deadline=300) is first
        path.write_text("other")
        assert not first.still_current()
        assert await tracker.resolve(Active.GOOD, operation_deadline=300) is None

    asyncio.run(run())
    assert count == int(result != "unknown")


def test_actual_vk_auth_identity_and_capability(tmp_path):
    calls = []

    def physical(req):
        calls.append(req.url.path)
        form = parse_qs(req.content.decode())
        assert req.url.host == "api.vk.ru" and form["access_token"] == [PHOTO]
        if len(calls) == 1:
            return httpx.Response(200, json={"response": [{"id": 42}]})
        assert form["group_id"] == ["7"]
        return httpx.Response(
            200, json={"response": {"upload_url": "https://up.vk.com/key"}}
        )

    _, tracker = candidate(
        tmp_path, VKPhotoVerifier(lambda: httpx.MockTransport(physical))
    )
    proof = asyncio.run(
        tracker.resolve(Active.ABSENT, operation_deadline=250, initial=True)
    )
    assert proof.still_current()
    assert calls == ["/method/users.get", "/method/photos.getWallUploadServer"]


def test_cli_default_and_unprotected_spec(tmp_path):
    async def run():
        assert await execute(parse([])) == "disabled"
        assert await execute(parse(["preflight"])) == "not_admitted"

    asyncio.run(run())
    path = tmp_path / "spec"
    path.write_text("{}")
    path.chmod(0o644)
    with path.open("rb") as file, pytest.raises(ValueError, match="unprotected"):
        read_spec(file.fileno())


async def grant_identity_fixture(f, role, identity_schema_expected):
    # The explicit migration case rebuilds the historical V5 schema, where
    # these new relations must remain absent. Require a coherent fixture pair.
    identity = (
        await f.sql(
            """SELECT to_regclass('publication_f6.vk_identity_policy') IS NOT NULL,
                      to_regclass('publication_f6.vk_identity_confirmed') IS NOT NULL"""
        )
    ).one()
    assert tuple(identity) == (identity_schema_expected, identity_schema_expected)
    if identity_schema_expected:
        await f.sql(
            f"GRANT SELECT ON publication_f6.vk_identity_policy,publication_f6.vk_identity_confirmed TO {role}"
        )


async def provision(f, physical, *, seconds=2, identity_schema_expected=True):
    # Diagnostic migration deliberately rejects schema-owner runtime. Keep
    # the fixture administrator for seed/readback, separate restricted login
    # for the existing runtime flow; observation is INSERT-only.
    role = "runtime_" + uuid4().hex
    password = uuid4().hex
    await f.sql(f"CREATE ROLE {role} LOGIN NOINHERIT PASSWORD '{password}'")
    engine = create_async_engine(
        f.engine.url.set(username=role, password=password),
        hide_parameters=True,
        connect_args={"timeout": 3},
    )
    f.runtime_resources.append((role, engine))
    await grant_identity_fixture(f, role, identity_schema_expected)
    for statement in (
        f"GRANT USAGE ON SCHEMA publication_f6 TO {role}",
        f"GRANT SELECT ON publication_f6.target,publication_f6.free_policy,publication_f6.runtime_arm,publication_f6.appointment,publication_f6.prep_budget,publication_f6.event,publication_f6.retired_control_valid,publication_f6.vk_run,publication_f6.vk_item,publication_f6.vk_intent,publication_f6.generation_item,publication_f6.generation_diagnostic,publication_f6.caption_attempt TO {role}",
        f"GRANT INSERT ON publication_f6.appointment,publication_f6.prep_budget,publication_f6.event,publication_f6.vk_run,publication_f6.vk_item,publication_f6.vk_intent,publication_f6.generation_item,publication_f6.generation_diagnostic,publication_f6.caption_attempt,publication_f6.vk_verify_observation TO {role}",
        f"GRANT UPDATE ON publication_f6.appointment,publication_f6.prep_budget,publication_f6.vk_item,publication_f6.vk_intent,publication_f6.generation_item,publication_f6.caption_attempt TO {role}",
        f"GRANT USAGE ON ALL SEQUENCES IN SCHEMA publication_f6 TO {role}",
        f"GRANT EXECUTE ON FUNCTION publication_f6.claim_policy_limit(text,integer,bigint,boolean,text,text) TO {role}",
    ):
        await f.sql(statement)
    await f.sql("DELETE FROM publication_f6.appointment")
    await f.sql(
        "INSERT INTO publication_f6.free_policy VALUES (:account,10)", account=ACCOUNT
    )
    await f.sql(
        "UPDATE publication_f6.target SET free_account=:account,free_model='cf_flux_klein'",
        account=ACCOUNT,
    )
    due = (
        await f.sql(
            "SELECT clock_timestamp()+CAST(:seconds AS integer)*interval '1 second'",
            seconds=seconds,
        )
    ).scalar_one()
    spec = RuntimeSpec(
        source="b" * 40,
        image="sha256:" + "c" * 64,
        host="fixture",
        schema="publication_f6",
        database="vk_test",
        db_role=role,
        restore_floor=3,
        target="one",
        owner=uuid4(),
        channel=uuid4(),
        group=7,
        photo_account="42",
        generation_account=ACCOUNT,
        occurrence=uuid4(),
        due=due,
        deadline=due + timedelta(seconds=30),
        epoch=1,
        photo_source="photo",
        wall_source="wall",
        reader_source="reader",
        entry_source=RESOLVER,
        enabled=True,
    )
    await f.sql(
        "INSERT INTO publication_f6.runtime_arm VALUES('one',:due,:hash,true)",
        due=due,
        hash=spec.plan_hash(),
    )

    async def prove(plan):
        return DeploymentProof(
            plan.plan_hash(),
            spec.source,
            spec.image,
            spec.host,
            3,
            True,
            True,
            datetime.now(UTC) + timedelta(seconds=20),
        )

    async def authority():
        return DirectFreeAuthority(
            ACCOUNT, datetime.now(UTC) + timedelta(seconds=20), True, True, True, True
        )

    async def provider():
        settings = SimpleNamespace(
            CLOUDFLARE_API_TOKEN=TOKEN,
            CLOUDFLARE_ACCOUNT_ID=ACCOUNT,
            OPEN_ROUTER_API_KEY="",
            HUGGING_FACE_API_KEY="",
            POLLEN_API_KEY="",
        )

        async def billing(account):
            return SimpleNamespace(
                provider="cloudflare",
                account_id=account,
                dashboard_status="free",
                machine_status="unverified",
                dashboard_observed_at=datetime.now(UTC),
            )

        return ProviderRole(
            RESOLVER, settings, DailyWorkersFreePolicy(ACCOUNT, billing), authority
        )

    scope = Scope("42", 7, str(spec.channel), "photo")
    roles = RoleBindings(
        AsyncMock(side_effect=provider),
        AsyncMock(return_value=PhotoRole("photo", PHOTO, lambda: True, scope)),
        AsyncMock(return_value=RoleSecret("wall", WALL)),
        AsyncMock(return_value=RoleSecret("reader", READER)),
    )
    return Runtime(
        spec,
        engine,
        prove,
        roles,
        transport_factory=lambda: httpx.MockTransport(physical),
    )


async def cli(runtime, mode):
    # Old fixture-runtime cases exercise the same service; literal CLI provision is
    # covered independently by test_deployment_resolver. Bind a distinct synthetic
    # invocation exactly as the production child does, without a legacy observer.
    if mode == "preflight":
        return await runtime.preflight()
    if mode == "publication-proof":
        return await runtime.publication_proof()
    from app.publication_queue.vk_diagnostics import Collector, collect

    invocation = uuid4()
    runtime.bind_diagnostic_run(invocation)
    with collect(
        Collector(
            runtime.spec.target, runtime.spec.due, runtime.spec.occurrence, invocation
        )
    ):
        return await runtime.once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "content,expected",
    [
        ("exact_ref_match", "confirmed"),
        ("unverified", "confirmed_unverified"),
        (None, "not_admitted"),
    ],
)
async def test_generic_identity_proof_is_bounded_and_read_only(
    monkeypatch, content, expected
):
    spec = SimpleNamespace(
        target="fixture",
        due=datetime.now(UTC),
        prepare_at=datetime.now(UTC),
        deadline=datetime.now(UTC),
        epoch=3,
        group=7,
        occurrence=UUID(int=42),
        source="a" * 40,
        identity_source_tree="b" * 40,
        image="sha256:" + "c" * 64,
        identity_policy_version=1,
        plan_hash=lambda: "d" * 64,
    )
    conn = SimpleNamespace(
        execute=AsyncMock(
            side_effect=[None, SimpleNamespace(scalar_one_or_none=lambda: content)]
        )
    )
    engine = MagicMock()
    engine.begin.return_value.__aenter__.return_value = conn
    denied = MagicMock(side_effect=AssertionError("proof must not construct VK"))
    rt = Runtime(spec, engine, None, None, transport_factory=denied)
    preflight = AsyncMock()
    monkeypatch.setattr(rt, "_preflight", preflight)
    timeout = MagicMock(wraps=asyncio.timeout)
    monkeypatch.setattr(asyncio, "timeout", timeout)

    assert await cli(rt, "publication-proof") == expected

    timeout.assert_called_once_with(5)
    preflight.assert_awaited_once_with(enforce_window=False)
    engine.begin.assert_called_once()
    read_only, proof = conn.execute.await_args_list
    assert str(read_only.args[0]) == "SET TRANSACTION READ ONLY"
    assert "SELECT ic.content_status" in str(proof.args[0])
    assert proof.args[1] == dict(
        target="fixture",
        due=spec.due,
        prepare=spec.prepare_at,
        deadline=spec.deadline,
        epoch=3,
        group=7,
        digest="d" * 64,
        occurrence=UUID(int=42),
        source="a" * 40,
        source_tree="b" * 40,
        image="sha256:" + "c" * 64,
        version=1,
    )
    denied.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "worker_status,report_status,post,expected",
    [
        ("confirmed", "exact_ref_match", 91, "confirmed"),
        ("confirmed", "unverified", 91, "confirmed_unverified"),
        ("confirmed_unverified", "exact_ref_match", 91, "confirmed_unverified"),
        ("confirmed_unverified", "unverified", 91, "confirmed_unverified"),
        ("confirmed", "exact_ref_match", 92, "accepted_unverified"),
        ("confirmed_unverified", "exact_ref_match", 92, "accepted_unverified"),
        ("confirmed", "absent", None, "accepted_unverified"),
        ("confirmed", "stale", None, "accepted_unverified"),
        ("confirmed_unverified", "timeout", None, "accepted_unverified"),
        ("accepted_unverified", "unused", None, "accepted_unverified"),
    ],
)
async def test_scoped_publish_requires_current_exact_report(
    monkeypatch, worker_status, report_status, post, expected
):
    from app.publication_queue import derivative_reuse_r3 as reuse

    spec = SimpleNamespace(
        due=datetime.now(UTC),
        group=7,
        channel=UUID(int=5),
        photo_account="42",
        photo_source="photo",
        wall_source="wall",
        reader_source="reader",
    )
    scope = Scope("42", 7, str(spec.channel), "photo")
    roles = RoleBindings(
        None,
        AsyncMock(return_value=PhotoRole("photo", PHOTO, lambda: True, scope)),
        AsyncMock(return_value=RoleSecret("wall", WALL)),
        AsyncMock(return_value=RoleSecret("reader", READER)),
    )
    denied = MagicMock(side_effect=AssertionError("no repeat wire"))
    rt = Runtime(spec, None, None, roles, transport_factory=denied)
    queue = MagicMock(spec=reuse._ReuseVKQueue)
    queue._acknowledged_post = 91
    worker = MagicMock()
    worker.send_once = AsyncMock(return_value=worker_status)
    monkeypatch.setattr(reuse, "VKWorker", MagicMock(return_value=worker))

    async def report(_):
        if report_status == "absent":
            return None
        if report_status == "stale":
            raise reuse.BlockedError
        if report_status == "timeout":
            await asyncio.sleep(0)
            pytest.fail("report was not cancelled")
        return reuse.ReusePublicationReport("confirmed", post, report_status)

    original_timeout = asyncio.timeout
    timeout = MagicMock(
        side_effect=lambda delay: original_timeout(
            0 if report_status == "timeout" else delay
        )
    )
    monkeypatch.setattr(asyncio, "timeout", timeout)
    read_report = AsyncMock(side_effect=report)
    assert await reuse._publish_scoped(rt, queue, read_report) == expected
    worker.send_once.assert_awaited_once_with(spec.due)
    if report_status == "unused":
        read_report.assert_not_awaited()
    else:
        timeout.assert_called_once_with(5)
        read_report.assert_awaited_once_with(rt)
    denied.assert_not_called()


@pytest.mark.parametrize(
    "mode",
    [
        "happy",
        "ack",
        "unknown",
        "bad_read",
        "redirect",
        "bad_roles",
        "lost_handle",
        "bool_id",
    ],
)
def test_real_cli_actual_routes(cluster, mode, monkeypatch):  # noqa: F811
    async def check(f):
        calls = []
        caption = "Кот и дебют."

        async def physical(req):
            method = req.url.path.split("/")[-1]
            calls.append(method)
            assert req.method == "POST"
            form = (
                parse_qs(req.content.decode(errors="replace"))
                if not req.headers.get("content-type", "").startswith("multipart/")
                else {}
            )
            if req.url.host == "api.cloudflare.com":
                return response(len(calls) - 1)
            if method == "photos.getWallUploadServer":
                assert form["access_token"] == [PHOTO] and form["group_id"] == ["7"]
                return httpx.Response(
                    200,
                    json={
                        "response": {
                            "upload_url": f"https://up.vk.com/upload-{calls.count(method)}?cap=SYNTHETIC"
                        }
                    },
                )
            if method.startswith("upload-"):
                assert not form and req.url.host == "up.vk.com"
                return httpx.Response(
                    200, json={"photo": "synthetic", "server": 1, "hash": "fixture"}
                )
            if method == "photos.saveWallPhoto":
                assert form["access_token"] == [PHOTO]
                n = calls.count(method)
                photo = {"owner_id": 42, "id": n}
                if mode == "lost_handle":
                    photo["access_key"] = "SYNTHETIC_handle"
                return httpx.Response(200, json={"response": [photo]})
            if method == "wall.post":
                assert form["access_token"] == [WALL] and form["owner_id"] == ["-7"]
                assert form["attachments"] == [
                    "photo42_1,photo42_2,photo42_3,photo42_4"
                ]
                if mode == "unknown":
                    raise httpx.ReadTimeout("SYNTHETIC")
                if mode == "redirect":
                    return httpx.Response(
                        307, headers={"Location": "https://unexpected.invalid/"}
                    )
                return httpx.Response(
                    200, json={"response": {"post_id": 1 if mode == "bool_id" else 11}}
                )
            assert (
                method == "wall.getById"
                and form["access_token"] == [READER]
                and form["posts"] == (["-7_1"] if mode == "bool_id" else ["-7_11"])
            )
            return httpx.Response(
                200,
                json={
                    "response": [
                        {
                            "owner_id": -7,
                            "id": True if mode == "bool_id" else 11,
                            "text": "different" if mode == "bad_read" else caption,
                            "attachments": [
                                {"type": "photo", "photo": {"owner_id": 42, "id": n}}
                                for n in range(1, 5)
                            ],
                        }
                    ]
                },
            )

        runtime = await provision(f, physical, seconds=4)
        assert await cli(runtime, "preflight") == "preflight_ok"
        assert await f.sql("SELECT * FROM publication_f6.appointment")
        assert (
            await f.sql("SELECT count(*) FROM publication_f6.appointment")
        ).scalar_one() == 0
        runtime.roles.provider.assert_not_awaited()
        assert not calls
        assert await cli(runtime, "run-once") == "ready"
        assert len(calls) == 5
        if mode in ("happy", "unknown", "ack"):
            prep_events = (
                await f.sql(
                    "SELECT kind,at FROM publication_f6.event WHERE target='one' ORDER BY seq"
                )
            ).all()
            assert [r.kind for r in prep_events] == [
                "scheduled",
                "preparing",
                "prepare_started",
                "ready",
            ]
            assert [r.at for r in prep_events] == sorted(r.at for r in prep_events)
        wait = (runtime.spec.due - datetime.now(UTC)).total_seconds()
        if wait > 0:
            await asyncio.sleep(wait + 0.01)
        if mode == "ack":
            from app.publication_queue.vk_queue import VKQueue

            reserve = VKQueue.reserve

            async def lost(self, lease, request, prev):
                ack = await reserve(self, lease, request, prev)
                if request.stage == "wall":
                    raise TimeoutError
                return ack

            monkeypatch.setattr(VKQueue, "reserve", lost)
        if mode == "lost_handle":
            from app.publication_queue.vk_queue import VKQueue

            finish = VKQueue.finish

            async def lost_finish(self, lease, intent, result):
                complete = await finish(self, lease, intent, result)
                if intent.stage == "save" and intent.ordinal == 4:
                    raise TimeoutError("SYNTHETIC_handle")
                return complete

            monkeypatch.setattr(VKQueue, "finish", lost_finish)
        if mode == "bad_roles":
            runtime.roles.reader.return_value = RoleSecret("reader", WALL)
        assert (
            await cli(runtime, "run-once")
            == {
                "happy": "confirmed",
                "ack": "unknown",
                "unknown": "unknown",
                "bad_read": "accepted_unverified",
                "bool_id": "accepted_unverified",
                "redirect": "unknown",
                "bad_roles": "not_admitted",
                "lost_handle": "upload_unknown",
            }[mode]
        )
        from app.publication_queue import vk_diagnostics as diag
        from app.publication_queue.vk_contract import Reason

        rows = (
            await f.sql(
                "SELECT stage,ordinal,seq,attempt,owner,epoch,finished_at,diagnostic_reason,diagnostic_v3 FROM publication_f6.vk_intent ORDER BY ordinal,stage,seq"
            )
        ).all()
        for row in rows:
            if row.finished_at is None:
                assert row.diagnostic_reason is None and row.diagnostic_v3 is None
                continue
            assert row.diagnostic_reason in {reason.value for reason in Reason}
            assert row.diagnostic_v3 is not None
            stock = diag.StockScope(
                runtime.spec.occurrence,
                runtime.spec.due,
                UUID(str(row.attempt)),
                UUID(str(row.owner)),
                row.epoch,
                row.stage,
                row.ordinal,
                row.seq,
            )
            observed = diag.correlate_intent_capsule(
                row.diagnostic_v3, stock, invocation=runtime._diagnostic_run
            )
            assert observed != diag.ABSENT_NOT_OBSERVED
            if row.stage == "wall" and mode == "unknown":
                assert observed[0].failure is diag.Failure.READ_TIMEOUT
                assert observed[0].marks & diag.Mark.INNER and observed[0].status == 0
        if mode == "happy":
            (raw,) = (
                await f.sql(
                    "SELECT diagnostic_v3 FROM publication_f6.event WHERE kind='confirmed'"
                )
            ).one()
            (record,) = diag.decode_capsule(
                raw,
                occurrence=runtime.spec.occurrence,
                due=runtime.spec.due,
                invocation=runtime._diagnostic_run,
            ).records
            assert (
                record.marks & diag.Mark.MATCH
                and not record.marks & diag.Mark.CONFIRMED
            )
        if mode in ("happy", "unknown", "ack"):
            publication_events = (
                await f.sql(
                    "SELECT kind,at FROM publication_f6.event WHERE target='one' ORDER BY seq"
                )
            ).all()
            tail = {
                "happy": [
                    "uploading",
                    "intent",
                    "transport_started",
                    "accepted",
                    "confirmed",
                ],
                "unknown": ["uploading", "intent", "transport_started", "unknown"],
                "ack": ["uploading", "intent"],
            }[mode]
            assert [r.kind for r in publication_events] == [
                r.kind for r in prep_events
            ] + tail
            assert publication_events[: len(prep_events)] == prep_events
            assert [r.at for r in publication_events] == sorted(
                r.at for r in publication_events
            )
        before_proof = len(calls)
        assert await cli(runtime, "publication-proof") == (
            "confirmed" if mode == "happy" else "not_admitted"
        )
        assert len(calls) == before_proof
        assert calls.count("wall.post") == int(
            mode not in ("ack", "bad_roles", "lost_handle")
        )
        assert calls.count("wall.getById") == int(
            mode in ("happy", "bad_read", "bool_id")
        )
        assert calls.count("photos.saveWallPhoto") == (0 if mode == "bad_roles" else 4)
        assert await cli(runtime, "run-once") in (
            "standby",
            "accepted_unverified",
            "not_admitted",
        )
        assert calls.count("wall.post") == int(
            mode not in ("ack", "bad_roles", "lost_handle")
        )

        if mode == "bool_id":
            from app.publication_queue.prep_worker import GenerationQueue

            assert (
                await f.sql("SELECT state FROM publication_f6.appointment")
            ).scalar_one() == "accepted"
            await f.sql(
                """
                INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline,predecessor)
                VALUES ('one',CAST(:due AS timestamptz)+interval '2 seconds',
                    clock_timestamp()-interval '1 second',
                    CAST(:due AS timestamptz)+interval '30 seconds',:due)
            """,
                due=runtime.spec.due,
            )
            successor = await GenerationQueue(f.observer).claim_prep(
                await runtime._evidence(), lease=timedelta(seconds=30)
            )
            assert successor is None

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize(
    "kind",
    ["old_running", "wrong_scope", "wrong_db", "stale_epoch", "standby", "expired"],
)
def test_admission_blocks_without_resolving_roles(cluster, kind):  # noqa: F811
    async def check(f):
        runtime = await provision(
            f,
            lambda req: pytest.fail("unadmitted wire"),
            seconds=720 if kind == "standby" else 3,
        )
        if kind == "old_running":
            original = runtime.prove

            async def prove(spec):
                return replace(await original(spec), old_publisher_disabled=False)

            runtime.prove = prove
        elif kind == "wrong_scope":
            runtime.spec = replace(runtime.spec, group=8)
        elif kind == "wrong_db":
            runtime.spec = replace(runtime.spec, database="unintended")
        elif kind == "stale_epoch":
            await f.sql("UPDATE publication_f6.target SET epoch=2")
        elif kind == "expired":
            runtime.spec = replace(
                runtime.spec,
                due=datetime.now(UTC) - timedelta(seconds=30),
                deadline=datetime.now(UTC) - timedelta(seconds=5),
            )
            await f.sql(
                """INSERT INTO publication_f6.runtime_arm VALUES('one',:due,:hash,true)""",
                due=runtime.spec.due,
                hash=runtime.spec.plan_hash(),
            )
        assert await cli(runtime, "run-once") == {
            "standby": "standby",
            "expired": "closed",
        }.get(kind, "not_admitted")
        for role in (
            runtime.roles.provider,
            runtime.roles.photo,
            runtime.roles.community,
            runtime.roles.reader,
        ):
            role.assert_not_awaited()
        assert (
            await f.sql("SELECT count(*) FROM publication_f6.appointment")
        ).scalar_one() == 0

    asyncio.run(scenario(cluster, check))


def test_two_actual_runtime_workers_one_preparation(cluster):  # noqa: F811
    async def check(f):
        entered, release = asyncio.Event(), asyncio.Event()
        calls = []

        async def physical(req):
            n = len(calls)
            calls.append(req.url.path)
            if n == 0:
                entered.set()
                await release.wait()
            return response(n)

        first = await provision(f, physical, seconds=20)
        second = Runtime(
            first.spec,
            first.engine,
            first.prove,
            first.roles,
            transport_factory=first.transport_factory,
        )
        task = asyncio.create_task(cli(first, "run-once"))
        try:
            await asyncio.wait_for(entered.wait(), 10)
            assert await cli(second, "run-once") == "idle"
            assert len(calls) == 1
        finally:
            release.set()
            assert await task == "ready"
        assert len(calls) == 5

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize(
    "case",
    ["gzip", "bad_gzip", "bad_quota", "read", "close", "migration", "historical"],
)
def test_ranked_runtime_caption_response_v3(
    cluster, case, capsys, caplog, monkeypatch  # noqa: F811
):  # noqa: F811
    original_dns = socket.getaddrinfo

    def fixture_dns(host, *args, **kwargs):
        assert host == "127.0.0.1"
        return original_dns(host, *args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", fixture_dns)

    async def check(f):
        calls = []
        raw = None

        def physical(req):
            nonlocal raw
            calls.append(req)
            assert req.url.host == "api.cloudflare.com"
            if len(calls) > 1:
                return response(len(calls) - 1)
            assert req.headers["Accept-Encoding"] == "identity"
            status = 200
            fault = None
            value = gzip.compress(PAYLOAD)
            headers = {"Content-Encoding": "gzip"}
            if case in ("bad_gzip", "migration"):
                value = value[:-1] + SENTINEL.encode()
            if case == "bad_quota":
                status = 429
                value = gzip.compress(b'{"success":false,"errors":[{"code":3036.0}]}')
            if case in ("read", "close"):
                fault = case
            raw = Raw(value, fault=fault)
            return httpx.Response(status, headers=headers, stream=raw)

        if case in ("migration", "historical"):
            from pathlib import Path

            from sqlalchemy import text

            from f6_tests.test_expiry_caption_composite import seed_slot
            from f6_tests.test_queue_supervisor import plans

            schema = Path("app/publication_queue/schema.sql").read_text()
            async with f.engine.begin() as conn:
                await conn.execute(text("DROP SCHEMA publication_f6 CASCADE"))
                raw = (await conn.get_raw_connection()).driver_connection
                await raw.execute(schema.split("-- END CAPTION FALLBACK SCHEMA")[0])
                await raw.execute(
                    Path("deploy/catruler-queue/caption-projection-v2.sql").read_text()
                )
            await f.seed()
            if case == "historical":
                old = plans(datetime.now(UTC) - timedelta(days=1))[0].control
                await seed_slot(f, old, v2=True)
                await f.sql(
                    """
                    UPDATE publication_f6.caption_attempt SET state='unknown',reason='caption_shape',
                       stage='response',finished_at=reserved_at+interval '1 second',
                       handler_entered=true,http_status=200 WHERE due=:due
                """,
                    due=old.due,
                )
                original = (
                    await f.sql(
                        """
                    SELECT to_jsonb(c) FROM publication_f6.caption_attempt c WHERE due=:due
                """,
                        due=old.due,
                    )
                ).scalar_one()
            for filename in (
                "caption-body-v3.sql",
                "caption-admission-diagnostics.sql",
                "queue-expiry-reconcile.sql",
                "vk-intent-diagnostics-v1.sql",
                "vk-temp-diagnostics-v4.sql",
                "vk-temp-diagnostics-v5.sql",
            ):
                async with f.engine.connect() as conn:
                    raw = (await conn.get_raw_connection()).driver_connection
                    await raw.execute(
                        Path("deploy/catruler-queue", filename).read_text()
                    )
            if case == "historical":
                after = (
                    await f.sql(
                        """
                    SELECT to_jsonb(c) FROM publication_f6.caption_attempt c WHERE due=:due
                """,
                        due=old.due,
                    )
                ).scalar_one()
                assert after == original | {"atomic_rank0": False}
                assert after["reason"] == "caption_shape" and not calls
                return

        runtime = await provision(
            f, physical, seconds=100, identity_schema_expected=case != "migration"
        )
        provider = runtime.roles.provider.side_effect

        async def ranked():
            return replace(await provider(), caption_roles=(None, None))

        runtime.roles.provider.side_effect = ranked
        assert await cli(runtime, "preflight") == "preflight_ok"
        assert not calls
        result = await cli(runtime, "run-once")
        assert raw.closes == 1
        history = (
            await f.sql(
                """
            SELECT rank,state,stage,reason,http_status,handler_entered
            FROM publication_f6.caption_attempt ORDER BY rank
        """
            )
        ).all()
        assert (
            await f.sql("SELECT count(*) FROM publication_f6.vk_intent")
        ).scalar_one() == 0
        if case == "gzip":
            assert result == "ready" and len(calls) == 5
            assert list(map(tuple, history)) == [
                (0, "winner", "response", "caption_accepted", 200, True)
            ]
        else:
            assert result == "prep_unresolved" and len(calls) == 1
            reasons = {
                "bad_gzip": "caption_decode",
                "migration": "caption_decode",
                "bad_quota": "caption_quota_unconfirmed",
                "read": "caption_body_read",
                "close": "caption_body_close",
            }
            reason = reasons[case]
            assert tuple(history[0]) == (
                0,
                "unknown",
                "transport" if case in ("read", "close") else "response",
                reason,
                429 if case == "bad_quota" else 200,
                True,
            )
            assert [r.state for r in history[1:]] == ["skipped", "skipped"]
            await cli(runtime, "run-once")
            assert len(calls) == 1
        logs = capsys.readouterr()
        evidence = str(history) + logs.out + logs.err + caplog.text
        assert all(
            secret not in evidence for secret in (TOKEN, SENTINEL, PHOTO, WALL, READER)
        )

    asyncio.run(scenario(cluster, check))


def test_exact_ready_waits_db_only_without_resolving_any_role(cluster):  # noqa: F811
    async def check(f):
        calls = []

        def physical(req):
            calls.append(req)
            return response(len(calls) - 1)

        runtime = await provision(f, physical, seconds=60)
        assert await runtime.once() == "ready" and len(calls) == 5
        for role in (
            runtime.roles.provider,
            runtime.roles.photo,
            runtime.roles.community,
            runtime.roles.reader,
        ):
            role.reset_mock()
        assert await runtime.preparation_preflight() == "standby"
        assert await runtime.once() == "standby"
        for role in (
            runtime.roles.provider,
            runtime.roles.photo,
            runtime.roles.community,
            runtime.roles.reader,
        ):
            role.assert_not_awaited()
        assert len(calls) == 5
        assert (
            await f.sql("SELECT count(*) FROM publication_f6.vk_intent")
        ).scalar_one() == 0

    asyncio.run(scenario(cluster, check))
