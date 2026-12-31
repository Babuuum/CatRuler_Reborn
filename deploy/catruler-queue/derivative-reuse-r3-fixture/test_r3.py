"""Actual R1/R2 copy + synthetic VK R3 direct Runtime, owned socket only."""

# ruff: noqa: E402
import asyncio
import importlib.util
import json
import logging
import sys
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from urllib.parse import parse_qs
from uuid import UUID, uuid4

import httpx
from sqlalchemy import text

D = Path(__file__).parent
REPO = D.parents[2]
sys.path.insert(0, str(REPO))
from app.publication_queue.derivative_admission import (
    CurrentOwnerApprovalV2,
    DerivativeJobPlanV2,
    TrustedDerivativeScopeV2,
    materialize_derivative_v2,
)
from app.publication_queue.derivative_reuse_r1 import _catalog
from app.publication_queue.derivative_reuse_r2 import _configure, seal_reuse_scope_r2
from app.publication_queue.derivative_reuse_r3 import (
    SyntheticReuseTransportFactory,
    _ReuseVKQueue,
)
from app.publication_queue.domain import Evidence
from app.publication_queue.photo_grant_candidate import Scope
from app.publication_queue.repository import Queue
from app.publication_queue.runtime import (
    DeploymentProof,
    RoleBindings,
    Runtime,
    _GatedTransport,
)
from app.publication_queue.runtime_vk import BoundVKTransport, PhotoRole, RoleSecret
from app.publication_queue.vk_contract import (
    Intent,
    Outcome,
    Reason,
    Stage,
    StageResult,
    Wire,
)
from app.publication_queue.vk_diagnostics import Collector, collect
from app.publication_queue.vk_queue import BlockedError, VKQueue

m = importlib.util.spec_from_file_location(
    "r1_synthetic_fixture", D.parent / "derivative-reuse-r1-fixture/test_r1.py"
)
r1 = importlib.util.module_from_spec(m)
m.loader.exec_module(r1)
EXTRA = (
    "r3-read-diff",
    "r3-wrong-post",
    "r3-temp-unknown",
    "r3-save-unknown",
    "r3-wall-unknown",
    "r3-old-ref",
    "r3-old-post",
    "r3-start-ack",
    "r3-terminal-ack",
    "r3-claim-ack",
    "r3-claim-race",
    "r3-intent-ack",
    "r3-drift",
    "r3-retry",
    "r3-malformed-save",
    "r3-save-intent-ack",
    "r3-save-finish-ack",
    "r3-wall-finish-ack",
    "r3-gate",
    "r3-gate2",
)
r1.NAMES = r1.NAMES + EXTRA
r1.common.NAMES = r1.NAMES
NAMES = r1.NAMES
engine = r1.engine
scalar = r1.scalar
exec_sql = r1.exec_sql
rejected = r1.rejected
expect_sqlstate = r1.expect_sqlstate
wait_until = r1.wait_until
ACCOUNT = r1.ACCOUNT
PHOTO = "vk1.a.synthetic-r3-photo"
WALL = "vk1.a.synthetic-r3-wall"
READER = "vk1.a.synthetic-r3-reader"


def seed_sql(due):
    sql = r1.seed_sql(due)
    old = "'exact','cap','fault','stale','remap'"
    assert sql.count(old) == 1
    return (
        sql.replace(old, old + "," + ",".join("'" + n + "'" for n in EXTRA))
        + f"\nUPDATE publication_f6.free_policy SET daily_prep_limit=40 WHERE account='{ACCOUNT}';\n"
    )


async def make_request(e, orig, mode, n, due):
    now = (await scalar(e, "SELECT clock_timestamp()")).astimezone(UTC)
    source_invocation = UUID(
        str(
            await scalar(
                e,
                "SELECT invocation FROM publication_f6.derivative_source_metadata_v1 WHERE target=:target",
                {"target": orig.target},
            )
        )
    )
    approved_destination = replace(
        orig, occurrence=r1.uid(500 + n), due=due, deadline=due + timedelta(minutes=3)
    )
    approval = CurrentOwnerApprovalV2(
        r1.uid(300 + n),
        r1.uid(400 + n),
        mode,
        orig.plan_hash(),
        orig.occurrence,
        source_invocation,
        orig.owner,
        orig.channel,
        orig.target,
        orig.group,
        ACCOUNT,
        orig.photo_account,
        r1.uid(500 + n),
        due,
        now,
        now + timedelta(minutes=5),
        approved_destination,
    )
    # Reuse exact phase-one canonical SQL commitment; bind values via SQL args.
    sql = (D.parent / "derivative-fixture/insert.sql").read_text()
    sql = sql.split("WITH p AS (", 1)[1]
    sql = "WITH p AS (" + sql
    sql = sql.format(n=n, key=n, mode=mode, target=orig.target)
    sql = sql.replace(
        "('00000000-0000-4001-8000-'||lpad(" + str(n) + "::text,12,'0'))::uuid",
        "CAST(:request AS uuid)",
    )
    sql = sql.replace(
        "s.due+interval '1 day'+" + str(n) + "*interval '1 hour'",
        "CAST(:destination_due AS timestamptz)",
    )
    sql = sql.replace(
        "('00000000-0000-4000-8000-'||lpad(" + str(n) + "::text,12,'0'))::uuid",
        "CAST(:occurrence AS uuid)",
    )
    sql = sql.replace(
        "encode(sha256(convert_to('synthetic approval '||"
        + str(n)
        + "::text,'UTF8')),'hex')",
        "CAST(:approval_digest AS text)",
    )
    async with e.begin() as c:
        await c.execute(
            text(sql),
            dict(
                request=approval.request_id,
                destination_due=due,
                occurrence=approval.destination_occurrence,
                approval_digest=approval.commitment(),
            ),
        )
    request_digest = await scalar(
        e,
        "SELECT request_digest FROM publication_f6.derivative_request_v1 WHERE request_id=:request",
        {"request": approval.request_id},
    )
    destination = replace(
        approved_destination,
        derivative_version=2,
        derivative_mode=mode,
        derivative_request_id=approval.request_id,
        derivative_request_digest=request_digest,
        derivative_approval_id=approval.approval_id,
    )
    return DerivativeJobPlanV2(destination), TrustedDerivativeScopeV2(
        orig, destination, approval
    )


def authority(proof):
    async def get(plan):
        return proof

    return get


class Stream(httpx.AsyncByteStream):
    def __init__(self, body):
        self.body = body

    async def __aiter__(self):
        yield self.body

    async def aclose(self):
        pass


def response(value):
    body = json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()
    return httpx.Response(
        200,
        headers={"content-type": "application/json", "content-length": str(len(body))},
        stream=Stream(body),
    )


class FixtureWire:
    def __init__(self, spec, source, mode):
        self.spec = spec
        self.source = source
        self.mode = mode
        self.calls = []
        self.saved = []
        self.wall_date = None
        self.post = source[0] + 30000

    async def __call__(self, req):
        method = req.url.path.split("/")[-1]
        self.calls.append(method)
        n = self.calls.count(method)
        assert req.method == "POST" and req.url.scheme == "https"
        if method == "photos.getWallUploadServer":
            form = parse_qs(req.content.decode())
            assert form == {
                "group_id": [str(self.spec.group)],
                "access_token": [PHOTO],
                "v": ["5.199"],
            }
            return response(
                {
                    "response": {
                        "upload_url": f"https://up.vk.com/upload-{n}?cap=SYNTHETIC"
                    }
                }
            )
        if method.startswith("upload-"):
            assert req.url.host == "up.vk.com" and req.headers[
                "content-type"
            ].startswith("multipart/form-data;")
            ordinal = len(self.saved) + 1
            assert self.source[2][ordinal - 1] in req.content
            if self.mode == "temp-unknown":
                raise httpx.ReadTimeout("synthetic")
            if (
                self.mode == "retry"
                and n == 1
                and len(self.saved) == 0
                and len([m for m in self.calls if m.startswith("upload-")]) == 1
            ):
                return httpx.Response(
                    503, headers={"content-length": "0"}, stream=Stream(b"")
                )
            return response(
                {
                    "photo": "synthetic-photo-result",
                    "server": 1,
                    "hash": "synthetic-hash",
                }
            )
        form = parse_qs(req.content.decode())
        if method == "photos.saveWallPhoto":
            assert form == {
                "group_id": [str(self.spec.group)],
                "access_token": [PHOTO],
                "v": ["5.199"],
                "photo": ["synthetic-photo-result"],
                "server": ["1"],
                "hash": ["synthetic-hash"],
            }
            if self.mode == "save-unknown":
                raise httpx.ReadTimeout("synthetic")
            if self.mode == "malformed-save":
                return response({"response": [{"owner_id": True, "id": 1}]})
            ref = self.source[3][0] if self.mode == "old-ref" else (12345, 10000 + n)
            self.saved.append(ref)
            return response({"response": [{"owner_id": ref[0], "id": ref[1]}]})
        if method == "wall.post":
            assert (
                form["access_token"] == [WALL]
                and form["owner_id"] == [f"-{self.spec.group}"]
                and form["message"] == [self.source[1]]
            )
            assert (
                form["attachments"]
                == [",".join(f"photo{o}_{p}" for o, p in self.saved)]
                and len(set(self.saved)) == 4
                and not set(self.saved) & set(self.source[3])
            )
            if self.mode == "wall-unknown":
                raise httpx.ReadTimeout("synthetic")
            self.wall_date = int(datetime.now(UTC).timestamp())
            return response(
                {
                    "response": {
                        "post_id": (
                            self.source[0] if self.mode == "old-post" else self.post
                        )
                    }
                }
            )
        assert method == "wall.getById" and form == {
            "posts": [f"-{self.spec.group}_{self.post}"],
            "access_token": [READER],
            "v": ["5.199"],
        }
        refs = (
            self.saved
            if self.mode != "read-diff"
            else [(o, p + 700) for o, p in self.saved]
        )
        return response(
            {
                "response": [
                    {
                        "owner_id": -self.spec.group,
                        "id": self.post + (1 if self.mode == "wrong-post" else 0),
                        "date": self.wall_date,
                        "text": self.source[1],
                        "attachments": [
                            {"type": "photo", "photo": {"owner_id": o, "id": p}}
                            for o, p in refs
                        ],
                    }
                ]
            }
        )


def runtime(worker, plan, scope, wire, *, version=3):
    spec = plan.destination
    poison = AsyncMock(side_effect=AssertionError("provider must never resolve"))
    switches = {"wrong": None, "current": True}

    async def prove(wanted):
        assert wanted == spec
        p = DeploymentProof(
            spec.plan_hash(),
            spec.source,
            spec.image,
            spec.host,
            spec.restore_floor,
            True,
            True,
            datetime.now(UTC) + timedelta(minutes=4),
            spec.identity_source_tree,
        )
        return replace(p, **switches["wrong"]) if switches["wrong"] else p

    roles = RoleBindings(
        poison,
        AsyncMock(
            return_value=PhotoRole(
                spec.photo_source,
                PHOTO,
                lambda: switches["current"],
                Scope(
                    spec.photo_account, spec.group, str(spec.channel), spec.photo_source
                ),
            )
        ),
        AsyncMock(return_value=RoleSecret(spec.wall_source, WALL)),
        AsyncMock(return_value=RoleSecret(spec.reader_source, READER)),
    )
    rt = Runtime(
        spec,
        worker,
        prove,
        roles,
        transport_factory=SyntheticReuseTransportFactory(wire),
    )
    rt.bind_reuse_scope(scope, catalog_version=version)
    rt.bind_diagnostic_run(uuid4())
    return rt, switches


def role_count(rt):
    return sum(
        x.await_count
        for x in (
            rt.roles.provider,
            rt.roles.photo,
            rt.roles.community,
            rt.roles.reader,
        )
    )


async def generic_rejected(call):
    try:
        await call
    except BlockedError:
        return
    raise AssertionError("generic derivative VK must raise exact BlockedError")


async def source_data(e, scope, due):
    async with e.begin() as c:
        row = (
            await c.execute(
                text(
                    "SELECT post_id,caption,frames FROM publication_f6.appointment WHERE (target,due)=(:target,:due)"
                ),
                {"target": scope.target, "due": due},
            )
        ).one()
        refs = (
            await c.execute(
                text(
                    "SELECT photo_owner,photo_id FROM publication_f6.vk_item WHERE (target,due)=(:target,:due) ORDER BY ordinal"
                ),
                {"target": scope.target, "due": due},
            )
        ).all()
        return (
            row.post_id,
            row.caption,
            tuple(row.frames),
            tuple(tuple(x) for x in refs),
        )


async def count(e, scope, table):
    assert table in (
        "event",
        "vk_run",
        "vk_item",
        "vk_intent",
        "vk_identity_read_lifecycle",
        "vk_identity_observation",
        "reuse_send_witness_v2",
        "generation_item",
        "caption_attempt",
        "generation_diagnostic",
        "expiry_audit",
        "fixture_item",
    )
    return await scalar(
        e,
        f"SELECT count(*) FROM publication_f6.{table} WHERE (target,due)=(:target,:due)",
        {"target": scope.target, "due": scope.due},
    )


async def publish(rt):
    s = rt.spec
    with collect(Collector(s.target, s.due, s.occurrence, rt._diagnostic_run)):
        return await rt.publish_once()


class LogProbe(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append(record.getMessage())


async def exercise(socket, due):
    e = engine(socket)
    log = logging.getLogger("httpx")
    previous_level = log.level
    probe = LogProbe()
    log.addHandler(probe)
    log.setLevel(logging.INFO)
    w1 = engine(socket, "catruler_queue_worker")
    w2 = engine(socket, "catruler_queue_worker")
    try:
        await wait_until(e, due + timedelta(seconds=31), 45)
        old = await r1.old_history(e, due)
        initial_quota = await r1.quota(e)
        async with e.begin() as c:
            await c.execute(text("SET LOCAL search_path=pg_catalog,pg_temp"))
            await rejected(_catalog(c, 2))
            await _catalog(c, 3)
        for worker in (w1, w2):
            assert (
                await scalar(
                    worker,
                    "SELECT current_user=session_user AND session_user='catruler_queue_worker'",
                )
                is True
            )
            for table in (
                "reuse_send_witness_v2",
                "reuse_material_origin_v2",
                "vk_identity_observation",
                "vk_identity_read_lifecycle",
            ):
                for stmt in ("SELECT count(*) FROM ", "DELETE FROM ", "TRUNCATE "):
                    await expect_sqlstate(
                        exec_sql(worker, stmt + "publication_f6." + table), "42501"
                    )
        future = (await scalar(e, "SELECT clock_timestamp()")).astimezone(
            UTC
        ) + timedelta(minutes=11)
        names = ("exact", *EXTRA)
        scopes = {}
        plans = {}
        wires = {}
        runtimes = {}
        for name in names:
            n = NAMES.index(name) + 1
            plan, proof = await make_request(e, r1.original(due, n), "reuse", n, future)
            assert (
                await materialize_derivative_v2(e, plan, r1.authority(proof))
                == "materialized_dormant"
            )
            scope = await seal_reuse_scope_r2(
                e, plan, r1.authority(proof), catalog_version=3
            )
            scopes[name] = scope
            plans[name] = plan
            mode = name.removeprefix("r3-") if name != "exact" else "happy"
            wire = FixtureWire(plan.destination, await source_data(e, scope, due), mode)
            wires[name] = wire
            runtimes[name] = runtime(w1, plan, scope, wire)
        first, switch = runtimes["exact"]
        assert await first.publish_once() == "not_admitted" and role_count(first) == 0
        wrong, _ = runtime(
            w1, plans["exact"], scopes["exact"], wires["exact"], version=2
        )
        assert await wrong.preflight() == "not_admitted" and role_count(wrong) == 0
        assert await first.preflight() == "preflight_ok"
        print("R3_V01_V02_EXACT_CATALOG_ROLE_PREWINDOW_ZERO_EFFECTS_OK", flush=True)
        await wait_until(e, future - timedelta(minutes=10) + timedelta(seconds=1), 120)
        for name, (rt, _) in runtimes.items():
            status, t = await rt.prepare_claim()
            assert status == "prep_claimed" and t is not None
            assert await rt.verify_prepare_claim(t) == "prep_claim_current"
            assert await rt.prepare_from_claim(t) == "ready"
            assert (
                await rt.preparation_ready_proof() == "ready_proven"
                and role_count(rt) == 0
            )
        assert await r1.quota(e) == initial_quota + len(names)
        assert await r1.old_history(e, due) == old
        print("R3_V04_ACTUAL_ALL_R2_PREPARATION_READY_ONE_DEBIT_EACH_OK", flush=True)
        # Stock ordinary positive belongs to unchanged preR3 fixture; separate
        # stock sweep target on R3 exercises exact unrelated no-op behavior.
        async with e.begin() as c:
            await c.execute(
                text("INSERT INTO publication_f6.free_policy VALUES(:account,3)"),
                {"account": "e" * 32},
            )
            await c.execute(
                text(
                    "INSERT INTO publication_f6.target(name,epoch,armed,legacy_stopped,restore_verified,free_account,free_model,wall_group_id) VALUES('r3-stock',1,true,true,true,:account,'cf_flux_klein',990)"
                ),
                {"account": "e" * 32},
            )
            await c.execute(
                text(
                    "INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline) VALUES('r3-stock',:due,:prepare,:deadline)"
                ),
                {
                    "due": future,
                    "prepare": future - timedelta(minutes=10),
                    "deadline": future + timedelta(minutes=3),
                },
            )
        await wait_until(e, future + timedelta(seconds=1), 680)
        # Conservative invalid proof/role/scope/transport before claim or roles.
        for fields in (
            {"source": "e" * 40},
            {"plan_hash": "f" * 64},
            {"valid_until": datetime.now(UTC) - timedelta(seconds=1)},
        ):
            switch["wrong"] = fields
            assert await publish(first) == "not_admitted" and role_count(first) == 0
        switch["wrong"] = None
        wrong_factory, _ = runtime(w1, plans["exact"], scopes["exact"], wires["exact"])
        wrong_factory.transport_factory = AsyncMock(
            side_effect=AssertionError("arbitrary transport")
        )
        assert (
            await publish(wrong_factory) == "not_admitted"
            and role_count(wrong_factory) == 0
            and wrong_factory.transport_factory.call_count == 0
        )
        await expect_sqlstate(
            exec_sql(
                e,
                "UPDATE publication_f6.runtime_arm SET plan_hash=repeat('f',64) WHERE (target,due)=(:target,:due)",
                {"target": "exact", "due": future},
            ),
            "23514",
        )

        # Old generic claim and old direct Queue cannot consume a derivative READY.
        async def evidence():
            return Evidence(
                "exact",
                1,
                ACCOUNT,
                "cf_flux_klein",
                future + timedelta(minutes=1),
                True,
                True,
                plans["exact"].destination.group,
            )

        assert await VKQueue(w1, evidence).claim(future) is None
        assert await Queue(e).claim_send(await evidence()) is None
        await rejected(r1.common.legacy_queue()(e).claim_send(await evidence()))
        from tools import catruler_queue_run as cli
        from tools import catruler_queue_supervisor as supervisor

        deny = AsyncMock(side_effect=AssertionError("no provision"))
        with (
            patch.object(cli, "read_spec", return_value=first.spec),
            patch.object(cli, "_diagnostic_sender", return_value=None),
            patch.object(cli, "resolve_runtime", deny),
        ):
            args = SimpleNamespace(
                mode="run-once", spec_fd=3, provision_fd=4, resolver=None, ticks=1
            )
            assert await cli.execute(args) == "not_admitted" and deny.await_count == 0
        with patch.object(
            supervisor, "_effect_fence", side_effect=AssertionError("no fence")
        ):
            assert supervisor.run_tick(first.spec) == "not_admitted"
        assert await first.once() == "not_admitted" and role_count(first) == 0
        admin = engine(socket, "catruler_queue_admin")
        try:
            rs = first.spec
            assert (
                await scalar(
                    admin,
                    "SELECT catruler_admin_prep.issue_v1(:approval,:occurrence,:target,:due,:epoch,CAST(:group AS bigint),:account,:sha,:image,:config,:plan,'catruler_queue_worker'::name,:deadline)",
                    dict(
                        approval=r1.uid(909),
                        occurrence=rs.occurrence,
                        target=rs.target,
                        due=rs.due,
                        epoch=rs.epoch,
                        group=rs.group,
                        account=ACCOUNT,
                        sha=rs.source,
                        image=rs.image,
                        config="f" * 64,
                        plan=rs.plan_hash(),
                        deadline=rs.deadline,
                    ),
                )
                is False
            )
        finally:
            await admin.dispose()
        print("R3_V02_INVALID_PROOF_FACTORY_ARM_GENERIC_DENY_OK", flush=True)
        # Actual rollback-only sentinel for original byte helper. SQL READY
        # and send admission still succeed without touching old payloads.
        scope = scopes["r3-drift"]
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        "CREATE OR REPLACE FUNCTION publication_f6.reuse_source_current_v2(s publication_f6.reuse_execution_scope_v2) RETURNS boolean LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp AS $$ BEGIN RAISE check_violation USING MESSAGE='synthetic original material inaccessible'; END $$"
                    )
                )
                await c.execute(text("SET LOCAL search_path=pg_catalog,pg_temp"))
                await rejected(_catalog(c, 3))
                await c.execute(
                    text("SET LOCAL SESSION AUTHORIZATION catruler_queue_worker")
                )
                args = scope.params() | {
                    "current_until": datetime.now(UTC) + timedelta(minutes=4),
                    "invocation": uuid4(),
                }
                assert (
                    await c.execute(
                        text(
                            "SELECT publication_f6.proof_reuse_ready_r2_v2(:target,:due,:scope,:occurrence,:plan,:request,:approval,:digest,:current_until)"
                        ),
                        args,
                    )
                ).scalar_one() is True
                assert (
                    await c.execute(
                        text(
                            "SELECT * FROM publication_f6.claim_reuse_send_v2(:target,:due,:scope,:occurrence,:plan,:request,:approval,:digest,:current_until,:invocation)"
                        ),
                        args,
                    )
                ).one().send_owner is not None
            finally:
                await tx.rollback()
        assert await count(e, scope, "reuse_send_witness_v2") == 0
        assert await runtimes["r3-drift"][0].preparation_ready_proof() == "ready_proven"
        print("R3_V02_METADATA_ONLY_SEND_SENTINEL_ROLLBACK_OK", flush=True)
        # Actual claim overlap and discarded ACK: target lock barrier + one
        # fresh successful claim, second cannot re-claim or debit.
        rta, _ = runtimes["r3-claim-race"]
        rtb, _ = runtime(
            w2, plans["r3-claim-race"], scopes["r3-claim-race"], wires["r3-claim-race"]
        )
        q2 = _ReuseVKQueue(rtb)
        race_scope = scopes["r3-claim-race"]
        async with w1.connect() as c:
            tx = await c.begin()
            try:
                await _configure(c, race_scope, catalog_version=3)
                pid = (await c.execute(text("SELECT pg_backend_pid()"))).scalar_one()
                assert pid != await scalar(w2, "SELECT pg_backend_pid()")
                args = race_scope.params() | {
                    "current_until": datetime.now(UTC) + timedelta(minutes=4),
                    "invocation": rta._diagnostic_run,
                }
                row = (
                    await c.execute(
                        text(
                            "SELECT * FROM publication_f6.claim_reuse_send_v2(:target,:due,:scope,:occurrence,:plan,:request,:approval,:digest,:current_until,:invocation)"
                        ),
                        args,
                    )
                ).one()
                assert row.send_owner is not None
                await expect_sqlstate(q2.acquire(), "55P03")
                await tx.commit()
            finally:
                await c.rollback()
        assert await count(e, race_scope, "reuse_send_witness_v2") == 1
        bind_sql = "SELECT publication_f6.bind_reuse_send_v2(:target,:due,:scope,:occurrence,:plan,:request,:approval,:digest,:current_until,:invocation,:owner,:attempt,:state,:stage,:ordinal,:seq)"
        exact = args | dict(
            owner=row.send_owner,
            attempt=row.attempt,
            state="uploading",
            stage=None,
            ordinal=None,
            seq=None,
        )
        assert await scalar(w2, bind_sql, exact) is True
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        "CREATE OR REPLACE FUNCTION publication_f6.reuse_source_current_v2(s publication_f6.reuse_execution_scope_v2) RETURNS boolean LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp AS $$ BEGIN RAISE check_violation USING MESSAGE='synthetic original material inaccessible'; END $$"
                    )
                )
                await c.execute(
                    text("SET LOCAL SESSION AUTHORIZATION catruler_queue_worker")
                )
                assert (await c.execute(text(bind_sql), exact)).scalar_one() is True
            finally:
                await tx.rollback()
        for mismatch in (
            {"scope": uuid4()},
            {"owner": uuid4()},
            {"invocation": uuid4()},
            {"state": "intent"},
            {"stage": "temp", "ordinal": 1, "seq": 1},
            {"current_until": datetime.now(UTC) - timedelta(seconds=1)},
        ):
            assert await scalar(w2, bind_sql, exact | mismatch) is False
        await expect_sqlstate(
            exec_sql(
                e,
                "UPDATE publication_f6.appointment SET state='upload_unknown' WHERE (target,due)=(:target,:due)",
                {"target": race_scope.target, "due": race_scope.due},
            ),
            "23514",
        )
        assert (
            role_count(rta) == role_count(rtb) == 0 and not wires["r3-claim-race"].calls
        )
        restarted, _ = runtime(
            w2, plans["r3-claim-race"], scopes["r3-claim-race"], wires["r3-claim-race"]
        )
        assert await publish(restarted) == "not_admitted" and role_count(restarted) == 0
        print(
            "R3_V03_ACTUAL_CONCURRENT_CLAIM_SINGLE_WITNESS_DISCARDED_ACK_OK", flush=True
        )
        # Exact leaf factory never executes for missing/wrong local commit,
        # wrong ticket/request/form, or stale independently supplied proof.
        for name in ("r3-gate", "r3-gate2"):
            rt, switch_gate = runtimes[name]
            q = _ReuseVKQueue(rt)
            lease = await q.acquire()
            assert await q.claim(future) is lease

            async def no_op():
                pass

            async def request_gate(gate, request):
                await q.gate_wire(gate, request, PHOTO, WALL, READER)

            leaf = Mock(side_effect=AssertionError("no leaf factory"))
            gate = _GatedTransport(no_op, leaf, check_request=request_gate)
            q.register_gate(gate)
            req = httpx.Request(
                "POST",
                "https://api.vk.ru/method/photos.getWallUploadServer",
                data={
                    "group_id": str(rt.spec.group),
                    "access_token": PHOTO,
                    "v": "5.199",
                },
            )
            await rejected(gate.handle_async_request(req))
            intent = Intent(lease.attempt, "temp", 1)
            generic = VKQueue(w1, q._current_evidence)
            assert (
                await count(e, scopes[name], "vk_intent") == 0
                and await count(e, scopes[name], "event") == 5
            )
            await generic_rejected(generic.reserve(lease, intent, None))
            assert (
                await count(e, scopes[name], "vk_intent") == 0
                and await count(e, scopes[name], "event") == 5
            )
            assert (await q.reserve(lease, intent, None)).request is intent
            await rejected(gate.handle_async_request(req))
            prior = (
                StageResult(Stage.GRANT, Wire.STARTED, Outcome.OK, Reason.SUCCESS),
                StageResult(Stage.TEMP, Wire.STARTED, Outcome.OK, Reason.SUCCESS),
            )
            save = Intent(lease.attempt, "save", 1, prior=prior)
            await generic_rejected(generic.reconcile_save(lease, save, intent))
            assert (
                await count(e, scopes[name], "vk_intent") == 1
                and await count(e, scopes[name], "event") == 5
            )
            bound = BoundVKTransport(
                rt.spec.group, PHOTO, WALL, lambda: gate, lambda: True
            )
            with q._temp_authority.activate(lease, intent, bound) as ticket:
                assert ticket is not None
                await rejected(gate.handle_async_request(req))  # no ticket.begin
                if name == "r3-gate":
                    wrong = httpx.Request(
                        "POST",
                        str(req.url),
                        data={
                            "group_id": str(rt.spec.group),
                            "access_token": "vk1.a.synthetic-wrong",
                            "v": "5.199",
                        },
                    )
                    ticket.begin(gate, wrong, "grant")
                    await rejected(
                        gate.handle_async_request(wrong)
                    )  # exact request, wrong form
                    await rejected(
                        gate.handle_async_request(req)
                    )  # different request identity
                else:
                    ticket.begin(gate, req, "grant")
                    switch_gate["wrong"] = {
                        "valid_until": datetime.now(UTC) - timedelta(seconds=1)
                    }
                    await rejected(gate.handle_async_request(req))
                    switch_gate["wrong"] = None
            assert (
                leaf.call_count == 0 and role_count(rt) == 0 and not wires[name].calls
            )
            assert (
                await count(e, scopes[name], "vk_intent") == 1
                and await count(e, scopes[name], "event") == 5
            )
        print(
            "R3_V02_V08_PRIVATE_COMMITTED_TICKET_FORM_AND_FRESH_PROOF_BEFORE_FACTORY_OK",
            flush=True,
        )
        for name in (
            "exact",
            "r3-read-diff",
            "r3-wrong-post",
            "r3-temp-unknown",
            "r3-save-unknown",
            "r3-wall-unknown",
            "r3-old-ref",
            "r3-old-post",
            "r3-retry",
            "r3-malformed-save",
        ):
            rt, _ = runtimes[name]
            wire = wires[name]
            result = await publish(rt)
            expected = {
                "exact": "confirmed",
                "r3-read-diff": "confirmed_unverified",
                "r3-wrong-post": "accepted_unverified",
                "r3-temp-unknown": "upload_unknown",
                "r3-save-unknown": "upload_unknown",
                "r3-wall-unknown": "unknown",
                "r3-old-ref": "upload_unknown",
                "r3-old-post": "unknown",
                "r3-retry": "confirmed",
                "r3-malformed-save": "upload_unknown",
            }[name]
            assert result == expected, (name, result, wire.calls)
            assert rt.roles.provider.await_count == 0
            if name in (
                "r3-temp-unknown",
                "r3-save-unknown",
                "r3-malformed-save",
                "r3-old-ref",
            ):
                assert (
                    wire.calls.count("photos.getWallUploadServer") == 1
                    and wire.calls.count("wall.post") == 0
                )
                assert wire.calls.count("photos.saveWallPhoto") == int(
                    name != "r3-temp-unknown"
                )
            if name in ("r3-wall-unknown", "r3-old-post"):
                assert (
                    wire.calls.count("wall.post") == 1
                    and wire.calls.count("wall.getById") == 0
                )
            if name == "r3-wrong-post":
                report = await rt.reuse_publication_report()
                assert (
                    report.state == "accepted" and report.content_status == "unverified"
                )
            assert (
                wire.calls.count("wall.post") <= 1
                and wire.calls.count("wall.getById") <= 1
            )
            if name in ("exact", "r3-retry", "r3-read-diff"):
                assert (
                    wire.calls.count("photos.saveWallPhoto") == 4
                    and wire.calls.count("wall.post")
                    == wire.calls.count("wall.getById")
                    == 1
                )
                report = await rt.reuse_publication_report()
                assert (
                    report.known_post == wire.post
                    and report.state == "confirmed"
                    and report.content_status
                    == ("unverified" if name == "r3-read-diff" else "exact_ref_match")
                )
            before = len(wire.calls)
            roles = role_count(rt)
            assert (
                await publish(rt) == "not_admitted"
                and len(wire.calls) == before
                and role_count(rt) == roles
            )
        print(
            "R3_V04_V05_V06_REAL_ADAPTER_EXACT_REFS_POST_MULTIPART_AND_UNKNOWN_NO_RETRY_OK",
            flush=True,
        )
        # Lost committed ACK at the exact stage; no successor dispatch or re-read.
        for name, method in (
            ("r3-claim-ack", "acquire"),
            ("r3-start-ack", "identity_read_ticket"),
            ("r3-terminal-ack", "record_identity"),
            ("r3-intent-ack", "reserve"),
            ("r3-save-intent-ack", "reserve"),
            ("r3-save-finish-ack", "finish"),
            ("r3-wall-finish-ack", "finish"),
        ):
            rt, _ = runtimes[name]
            wire = wires[name]
            original = getattr(_ReuseVKQueue, method)

            async def missing(self, *args, **kwargs):
                value = await original(self, *args, **kwargs)
                if method in ("reserve", "finish"):
                    desired = (
                        "save"
                        if name in ("r3-save-intent-ack", "r3-save-finish-ack")
                        else "wall"
                    )
                    if args[1].stage != desired:
                        return value
                raise RuntimeError("synthetic committed ACK loss")

            with patch.object(_ReuseVKQueue, method, missing):
                result = await publish(rt)
            assert result != "confirmed" and rt.roles.provider.await_count == 0
            if name == "r3-claim-ack":
                assert not wire.calls and role_count(rt) == 0
            if name == "r3-start-ack":
                assert (
                    wire.calls.count("wall.post") == 1
                    and wire.calls.count("wall.getById") == 0
                )
            if name == "r3-terminal-ack":
                assert (
                    wire.calls.count("wall.getById") == 1
                    and await rt.publication_proof() == "confirmed"
                )
            if name == "r3-intent-ack":
                assert wire.calls.count("wall.post") == 0
                await expect_sqlstate(
                    exec_sql(
                        e,
                        "UPDATE publication_f6.appointment SET state='unknown' WHERE (target,due)=(:target,:due)",
                        {"target": name, "due": future},
                    ),
                    "23514",
                )
            if name == "r3-save-intent-ack":
                assert wire.calls.count("photos.saveWallPhoto") == 0 and result in (
                    "save_intent_unresolved",
                    "temp_observed/save_unconfirmed",
                )
            if name == "r3-save-finish-ack":
                assert (
                    wire.calls.count("photos.saveWallPhoto") == 1
                    and wire.calls.count("wall.post") == 0
                )
                assert (
                    await scalar(
                        e,
                        "SELECT count(*) FROM publication_f6.vk_item WHERE (target,due)=(:target,:due) AND saved",
                        {"target": name, "due": future},
                    )
                    == 1
                )
            if name == "r3-wall-finish-ack":
                assert (
                    wire.calls.count("wall.post") == 1
                    and wire.calls.count("wall.getById") == 0
                )
                assert (await rt.reuse_publication_report()).state == "accepted"
            if name == "r3-start-ack":

                async def old_evidence():
                    return Evidence(
                        name,
                        rt.spec.epoch,
                        ACCOUNT,
                        "cf_flux_klein",
                        rt.spec.deadline,
                        True,
                        True,
                        rt.spec.group,
                    )

                before = [
                    await count(e, scopes[name], table)
                    for table in (
                        "event",
                        "vk_intent",
                        "vk_identity_read_lifecycle",
                        "vk_identity_observation",
                    )
                ]
                await generic_rejected(VKQueue(w1, old_evidence).known(future))
                assert [
                    await count(e, scopes[name], table)
                    for table in (
                        "event",
                        "vk_intent",
                        "vk_identity_read_lifecycle",
                        "vk_identity_observation",
                    )
                ] == before
            calls = len(wire.calls)
            roles = role_count(rt)
            assert (
                await publish(rt) == "not_admitted"
                and len(wire.calls) == calls
                and role_count(rt) == roles
            )
        print(
            "R3_V03_V06_COMMITTED_CLAIM_INTENT_START_TERMINAL_ACK_LOSS_NO_REPLAY_OK",
            flush=True,
        )
        # Scope drift exact source history and raw child evidence fail closed.
        rt, _ = runtimes["r3-drift"]
        await exec_sql(
            e, "UPDATE publication_f6.target SET armed=false WHERE name='r3-drift'"
        )
        try:
            assert (
                await publish(rt) == "not_admitted"
                and role_count(rt) == 0
                and not wires["r3-drift"].calls
            )
        finally:
            await exec_sql(
                e, "UPDATE publication_f6.target SET armed=true WHERE name='r3-drift'"
            )
        assert await rt.preparation_ready_proof() == "ready_proven"
        await expect_sqlstate(
            exec_sql(
                e,
                "INSERT INTO publication_f6.event(target,due,at,kind) VALUES('exact',:due,clock_timestamp(),'scheduled')",
                {"due": future},
            ),
            "23514",
        )
        # Direct sealed send report/bind stay metadata-only even if the R1
        # old byte helper is poisoned inside this rollback-only fixture tx.
        async with e.connect() as c:
            tx = await c.begin()
            try:
                await c.execute(
                    text(
                        "CREATE OR REPLACE FUNCTION publication_f6.reuse_source_current_v2(s publication_f6.reuse_execution_scope_v2) RETURNS boolean LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp AS $$ BEGIN RAISE check_violation USING MESSAGE='synthetic original material inaccessible'; END $$"
                    )
                )
                await c.execute(
                    text("SET LOCAL SESSION AUTHORIZATION catruler_queue_worker")
                )
                report_args = scopes["exact"].params() | {
                    "current_until": datetime.now(UTC) + timedelta(minutes=4)
                }
                report = (
                    await c.execute(
                        text(
                            "SELECT * FROM publication_f6.report_reuse_send_v2(:target,:due,:scope,:occurrence,:plan,:request,:approval,:digest,:current_until)"
                        ),
                        report_args,
                    )
                ).one()
                assert (
                    report.state == "confirmed"
                    and report.content_status == "exact_ref_match"
                )
            finally:
                await tx.rollback()
        assert await first.publication_proof() == "confirmed"
        assert await r1.old_history(e, due) == old and await r1.quota(
            e
        ) == initial_quota + len(names)
        before_events = {name: await count(e, scopes[name], "event") for name in names}
        # Actual elapsed deadline and existing stock sweep, no derivative update.
        await wait_until(e, future + timedelta(minutes=3, seconds=1), 200)
        for _ in range(3):
            await Queue(e).sweep(limit=100)
        assert (
            await scalar(
                e,
                "SELECT state FROM publication_f6.appointment WHERE target='r3-stock'",
            )
            == "missed"
        )
        assert (
            await scalar(
                e,
                "SELECT state FROM publication_f6.appointment WHERE (target,due)=('r3-claim-race',:due)",
                {"due": future},
            )
            == "uploading"
        )
        assert (
            await scalar(
                e,
                "SELECT state FROM publication_f6.appointment WHERE (target,due)=('r3-intent-ack',:due)",
                {"due": future},
            )
            == "intent"
        )
        expiry = engine(socket, "catruler_queue_expiry")
        try:
            for name in ("r3-claim-race", "r3-intent-ack"):
                rs = plans[name].destination
                assert (
                    await scalar(
                        expiry,
                        "SELECT publication_f6.expiry_transition(:target,:due,:prepare,:deadline,:plan,:epoch,:occurrence)",
                        dict(
                            target=rs.target,
                            due=rs.due,
                            prepare=rs.prepare_at,
                            deadline=rs.deadline,
                            plan=rs.plan_hash(),
                            epoch=rs.epoch,
                            occurrence=rs.occurrence,
                        ),
                    )
                    == "expiry_deferred"
                )
        finally:
            await expiry.dispose()
        assert all(
            [await count(e, scopes[n], "event") == before_events[n] for n in names]
        )
        for scope in scopes.values():
            for table in (
                "generation_item",
                "caption_attempt",
                "generation_diagnostic",
                "fixture_item",
                "expiry_audit",
            ):
                assert await count(e, scope, table) == 0
        assert await r1.old_history(e, due) == old and await r1.quota(
            e
        ) == initial_quota + len(names)
        assert await first.publication_proof() == "confirmed"
        print(
            "R3_V07_V08_ELAPSED_MIXED_STOCK_SWEEP_NO_DERIVATIVE_MUTATION_READ_ONLY_REPORT_OK",
            flush=True,
        )
    finally:
        log.removeHandler(probe)
        log.setLevel(previous_level)
        assert not any(
            secret in line
            for line in probe.records
            for secret in (
                PHOTO,
                WALL,
                READER,
                "cap=SYNTHETIC",
                "synthetic-photo-result",
                "synthetic-hash",
            )
        )
        await w1.dispose()
        await w2.dispose()
        await e.dispose()


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "seed":
        print(seed_sql(datetime.fromisoformat(sys.argv[2])))
    elif len(sys.argv) == 4 and sys.argv[1] == "test":
        with r1.common.exact_socket_fence(sys.argv[2]):
            asyncio.run(exercise(sys.argv[2], datetime.fromisoformat(sys.argv[3])))
    else:
        raise SystemExit("exact fixture arguments only")
