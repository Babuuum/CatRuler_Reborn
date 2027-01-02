"""Direct DB capsule binding; all inputs synthetic, no service access."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from app.publication_queue import vk_diagnostics as diag
from f6_tests.test_vk_durable import cluster  # noqa: F401


@pytest.fixture
def scope():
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


@pytest.mark.parametrize(
    "stage,ops,ordinal,seq,size",
    [
        ("temp", (diag.Op.GRANT,), 3, 2, 111),
        ("temp", (diag.Op.GRANT, diag.Op.UPLOAD), 3, 2, 176),
        ("save", (diag.Op.SAVE,), 3, 1, 111),
        ("wall", (diag.Op.WALL,), 0, 1, 111),
    ],
)
def test_exact_subset(scope, stage, ops, ordinal, seq, size):
    lease, collector = scope
    with diag.operation(lease, diag.Op.GRANT, 1):
        diag.mark(diag.Mark.CLIENT)
    for op in ops:
        with diag.operation(lease, op, ordinal, seq):
            diag.mark(diag.Mark.CLIENT)
    raw = diag.intent_capsule(
        lease,
        stage,
        ordinal,
        seq,
        occurrence=collector.occurrence,
        invocation=collector.run,
    )
    assert len(raw) == size
    packet = diag.decode_capsule(
        raw, occurrence=collector.occurrence, due=lease.due, invocation=collector.run
    )
    assert packet.version == 3
    assert tuple(r.association.op for r in packet.records) == ops
    assert all(
        r.association
        == diag.Association(
            lease.attempt.key, lease.owner, lease.epoch, ordinal, seq, r.association.op
        )
        for r in packet.records
    )
    assert collector.target.encode() not in raw


def test_verify_index_is_subset_local(scope):
    lease, collector = scope
    with diag.operation(lease, diag.Op.WALL):
        diag.mark(diag.Mark.CLIENT)
    with diag.operation(lease, diag.Op.VERIFY, known_post=91):
        diag.mark(diag.Mark.CLIENT)
        raw = diag.intent_capsule(
            lease,
            "verify",
            0,
            1,
            known_post=91,
            occurrence=collector.occurrence,
            invocation=collector.run,
        )
        assert (
            diag.intent_capsule(
                lease,
                "verify",
                0,
                1,
                known_post=92,
                occurrence=collector.occurrence,
                invocation=collector.run,
            )
            is None
        )
    assert collector.records[-1].verification == 2
    (read,) = diag.decode_capsule(raw).records
    assert read.verification == 1 and read.known_post == 91


@pytest.mark.parametrize(
    "corrupt", ["target", "due", "attempt", "owner", "epoch", "duplicate", "marks"]
)
def test_invalid_or_foreign_evidence_is_null(scope, corrupt):
    lease, collector = scope
    with diag.operation(lease, diag.Op.SAVE, 1):
        diag.mark(diag.Mark.CLIENT)
        if corrupt == "marks":
            diag.mark(diag.Mark.MATCH)
    if corrupt == "target":
        lease.target = "other"
    if corrupt == "due":
        lease.due += timedelta(seconds=1)
    if corrupt == "attempt":
        lease.attempt.key = uuid4()
    if corrupt == "owner":
        lease.owner = uuid4()
    if corrupt == "epoch":
        lease.epoch += 1
    if corrupt == "duplicate":
        with diag.operation(lease, diag.Op.SAVE, 1):
            diag.mark(diag.Mark.CLIENT)
    assert (
        diag.intent_capsule(
            lease,
            "save",
            1,
            1,
            occurrence=collector.occurrence,
            invocation=collector.run,
        )
        is None
    )


def test_pg_restricted_worker_native_close_confirm_and_cap(cluster):  # noqa: F811
    """Stock real PG queue; synthetic fake VK and restricted LOGIN only."""
    import asyncio
    import secrets

    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    from app.publication_queue.vk_queue import VKQueue, diagnostic_schema_ready
    from f6_tests.test_vk_durable import scenario

    async def check(f):
        role = "vk_diag_native_worker"
        password = secrets.token_hex(24)
        await f.sql(f"CREATE ROLE {role} LOGIN NOINHERIT PASSWORD '{password}'")
        worker = None
        try:
            # Exact synthetic role, no ownership, no observation read/update.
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
                pool_size=16,
                max_overflow=0,
            )
            async with worker.begin() as conn:
                assert (
                    await conn.execute(text("SELECT current_user,session_user"))
                ).one() == (role, role)
                assert await diagnostic_schema_ready(conn)
            f.proof = {"visible": False}
            occurrence = uuid4()
            invocation = uuid4()
            f.queue = VKQueue(
                worker,
                f.evidence,
                diagnostic_scope=(occurrence, invocation),
                observation_until=asyncio.get_running_loop().time() + 60,
            )
            with diag.collect(
                diag.Collector(f.e.target, f.due, occurrence, invocation)
            ):
                assert await f.worker().send_once(f.due) == "accepted_unverified"
            assert f.calls == ["grant", "upload", "save"] * 4 + ["wall"]
            rows = (
                await f.sql(
                    "SELECT stage,ordinal,seq,diagnostic_reason,diagnostic_v3 FROM publication_f6.vk_intent ORDER BY ordinal,stage,seq"
                )
            ).all()
            assert len(rows) == 9
            for stage, ordinal, seq, reason, raw in rows:
                assert reason == "success" and raw is not None
                packet = diag.decode_capsule(raw, occurrence=occurrence, due=f.due)
                assert len(raw) == (176 if stage == "temp" else 111)
                assert all(
                    r.association.ordinal == ordinal and r.association.seq == seq
                    for r in packet.records
                )

            # Observe the real negative read already recorded. Exercise the exact
            # INSERT-only statement independently with 16 simultaneous fresh IDs.
            from sqlalchemy.exc import DBAPIError

            from app.publication_queue.vk_queue import _INSERT_OBSERVATION

            lease, known = await f.queue.known(f.due)
            before = (
                await f.sql(
                    "SELECT slot,invocation,diagnostic_v3 FROM publication_f6.vk_verify_observation ORDER BY slot"
                )
            ).all()
            assert len(before) == 1 and before[0].slot == 1

            # Real PG lock and pool pressure on optional append: no new
            # observation, no change to authoritative accepted state; external
            # task cancellation remains cancellation rather than a success.
            async def optional_attempt(engine, margin=10):
                invocation = uuid4()
                q = VKQueue(
                    engine,
                    f.evidence,
                    diagnostic_scope=(occurrence, invocation),
                    observation_until=asyncio.get_running_loop().time() + margin,
                )
                with diag.collect(
                    diag.Collector(f.e.target, f.due, occurrence, invocation)
                ):
                    with diag.operation(lease, diag.Op.VERIFY, known_post=known.post):
                        diag.mark(diag.Mark.CLIENT)
                    await q.observe_unmatched((lease, known))

            async with f.observer.begin() as locker:
                await locker.execute(
                    text("SELECT target FROM publication_f6.appointment FOR UPDATE")
                )
                began = asyncio.get_running_loop().time()
                await optional_attempt(worker)
                assert asyncio.get_running_loop().time() - began < 1.5
                task = asyncio.create_task(optional_attempt(worker))
                await asyncio.sleep(0.02)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            tiny = create_async_engine(
                worker.url,
                hide_parameters=True,
                connect_args={"timeout": 2},
                pool_size=1,
                max_overflow=0,
            )
            try:
                async with tiny.connect():
                    began = asyncio.get_running_loop().time()
                    await optional_attempt(tiny)
                    assert asyncio.get_running_loop().time() - began < 1.5
            finally:
                await tiny.dispose()
            assert (
                await f.sql("SELECT count(*) FROM publication_f6.vk_verify_observation")
            ).scalar_one() == 1
            assert (
                await f.sql("SELECT state FROM publication_f6.appointment")
            ).scalar_one() == "accepted"

            # Keep authoritative appointment and prior rows untouched. New rows
            # are different invocations under the same known receipt.
            async def direct_insert(invocation):
                with diag.collect(
                    diag.Collector(f.e.target, f.due, occurrence, invocation)
                ):
                    with diag.operation(lease, diag.Op.VERIFY, known_post=known.post):
                        diag.mark(diag.Mark.CLIENT)
                    raw = diag.intent_capsule(
                        lease,
                        "verify",
                        0,
                        1,
                        known_post=known.post,
                        occurrence=occurrence,
                        invocation=invocation,
                    )
                assert raw is not None
                async with worker.begin() as conn:
                    result = await conn.execute(
                        text(_INSERT_OBSERVATION),
                        dict(
                            target=lease.target,
                            due=lease.due,
                            invocation=invocation,
                            attempt=lease.attempt.key,
                            owner=lease.owner,
                            epoch=lease.epoch,
                            post=known.post,
                            now=datetime.now(UTC),
                            raw=raw,
                        ),
                    )
                    return result.rowcount

            assert await direct_insert(UUID(str(before[0].invocation))) == 0
            fresh = [uuid4() for _ in range(16)]
            counts = await asyncio.gather(*(direct_insert(v) for v in fresh))
            assert set(counts) <= {0, 1} and sum(counts) == 7
            assert await direct_insert(UUID(str(before[0].invocation))) == 0
            negatives = (
                await f.sql(
                    "SELECT slot,invocation,diagnostic_v3 FROM publication_f6.vk_verify_observation ORDER BY slot"
                )
            ).all()
            assert [r.slot for r in negatives] == list(range(1, 9))
            assert len({r.invocation for r in negatives}) == 8
            for row in negatives:
                (record,) = diag.decode_capsule(
                    row.diagnostic_v3,
                    occurrence=occurrence,
                    due=f.due,
                    invocation=row.invocation,
                ).records
                assert (
                    record.association.op is diag.Op.VERIFY and record.known_post == 91
                )
                assert not record.marks & (diag.Mark.MATCH | diag.Mark.CONFIRMED)
            for forbidden in (
                "SELECT * FROM publication_f6.vk_verify_observation",
                "UPDATE publication_f6.vk_verify_observation SET slot=1",
                "DELETE FROM publication_f6.vk_verify_observation",
            ):
                with pytest.raises(DBAPIError):
                    async with worker.begin() as conn:
                        await conn.execute(text(forbidden))
            with pytest.raises(DBAPIError) as forbidden_slot:
                async with worker.begin() as conn:
                    await conn.execute(
                        text(
                            "INSERT INTO publication_f6.vk_verify_observation(target,due,slot,invocation,attempt,owner,epoch,known_post,at,diagnostic_v3) VALUES (:target,:due,9,:invocation,:attempt,:owner,:epoch,:post,:now,:raw)"
                        ),
                        dict(
                            target=lease.target,
                            due=lease.due,
                            invocation=uuid4(),
                            attempt=lease.attempt.key,
                            owner=lease.owner,
                            epoch=lease.epoch,
                            post=known.post,
                            now=datetime.now(UTC),
                            raw=before[0].diagnostic_v3,
                        ),
                    )
            assert forbidden_slot.value.orig.sqlstate == "23514"
            f.proof = {}
            invocation = uuid4()
            f.queue = VKQueue(
                worker,
                f.evidence,
                diagnostic_scope=(occurrence, invocation),
                observation_until=asyncio.get_running_loop().time() + 60,
            )
            with diag.collect(
                diag.Collector(f.e.target, f.due, occurrence, invocation)
            ):
                assert await f.worker().verify_known(f.due, f.e.target) == "confirmed"
            (raw,) = (
                await f.sql(
                    "SELECT diagnostic_v3 FROM publication_f6.event WHERE kind='confirmed'"
                )
            ).one()
            (record,) = diag.decode_capsule(
                raw, occurrence=occurrence, due=f.due
            ).records
            assert (
                record.marks & diag.Mark.MATCH
                and not record.marks & diag.Mark.CONFIRMED
            )
            assert f.calls == ["grant", "upload", "save"] * 4 + ["wall"]
        finally:
            if worker is not None:
                await worker.dispose()
            await f.sql(f"DROP OWNED BY {role}")
            await f.sql(f"DROP ROLE {role}")

    asyncio.run(scenario(cluster, check))


def test_occurrence_and_invocation_are_independent(scope):
    lease, collector = scope
    with diag.operation(lease, diag.Op.SAVE, 1):
        diag.mark(diag.Mark.CLIENT)
    assert (
        diag.intent_capsule(
            lease, "save", 1, 1, occurrence=uuid4(), invocation=collector.run
        )
        is None
    )
    assert (
        diag.intent_capsule(
            lease, "save", 1, 1, occurrence=collector.occurrence, invocation=uuid4()
        )
        is None
    )


def test_pg_additive_migration_idempotent_and_drift(cluster):  # noqa: F811
    import asyncio
    from pathlib import Path

    from app.publication_queue.vk_queue import (
        diagnostic_catalog_sha,
    )
    from f6_tests.test_vk_durable import scenario

    async def check(f):
        schema = (
            Path("app/publication_queue/schema.sql")
            .read_text()
            .split("-- BEGIN VK INTENT DIAGNOSTICS V1")[0]
        )
        migration = Path(
            "deploy/catruler-queue/vk-intent-diagnostics-v1.sql"
        ).read_text()
        async with f.engine.begin() as conn:
            raw = (await conn.get_raw_connection()).driver_connection
            await raw.execute("DROP SCHEMA publication_f6 CASCADE")
            await raw.execute(schema)
        await f.seed()
        # Stock historical event with unchanged 5-field projection.
        await f.sql(
            "INSERT INTO publication_f6.event(target,due,at,kind) VALUES ('one',:due,clock_timestamp(),'ready')",
            due=f.due,
        )
        original = (
            await f.sql("SELECT seq,target,due,at,kind FROM publication_f6.event")
        ).all()
        for _ in range(2):
            async with f.engine.connect() as conn:
                raw = (await conn.get_raw_connection()).driver_connection
                await raw.execute(migration)
            async with f.engine.begin() as conn:
                assert (
                    await diagnostic_catalog_sha(conn)
                    == "b8a07de04f855a432affcd6d91f7c3d338397a0d115a5cb9389ce4656febb600"
                )
            assert (
                await f.sql("SELECT seq,target,due,at,kind FROM publication_f6.event")
            ).all() == original
            assert (
                await f.sql(
                    "SELECT count(*) FROM publication_f6.event WHERE diagnostic_v3 IS NOT NULL"
                )
            ).scalar_one() == 0
        await f.sql(
            "ALTER TABLE publication_f6.vk_verify_observation DROP CONSTRAINT vk_verify_observation_slot_check"
        )
        with pytest.raises(Exception) as rejected:
            async with f.engine.connect() as conn:
                raw = (await conn.get_raw_connection()).driver_connection
                try:
                    await raw.execute(migration)
                finally:
                    # Discard aborted transaction, never retry migration.
                    if raw.is_in_transaction():
                        await raw.execute("ROLLBACK")
        assert getattr(rejected.value, "sqlstate", None) == "23514"

    asyncio.run(scenario(cluster, check))


def test_pg_runtime_readiness_cached_and_drift_denied(
    cluster, monkeypatch  # noqa: F811
):  # noqa: F811
    import asyncio

    from app.publication_queue import runtime as runtime_module
    from f6_tests.test_runtime_queue import provision
    from f6_tests.test_vk_durable import scenario

    async def check(f):
        calls = []
        original = runtime_module.diagnostic_schema_ready

        async def counted(conn, *, album=False):
            assert album is False
            calls.append(1)
            return await original(conn, album=album)

        monkeypatch.setattr(runtime_module, "diagnostic_schema_ready", counted)
        runtime = await provision(
            f, lambda _: pytest.fail("no external request"), seconds=30
        )
        assert await runtime.preflight() == "preflight_ok"
        assert await runtime.preflight() == "preflight_ok"
        assert calls == [1]
        role = runtime.spec.db_role
        await f.sql(
            f"REVOKE INSERT ON publication_f6.vk_verify_observation FROM {role}"
        )
        assert await runtime.preflight() == "not_admitted"
        assert calls == [1]
        await f.sql(f"GRANT INSERT ON publication_f6.vk_verify_observation TO {role}")
        assert await runtime.preflight() == "preflight_ok"
        assert calls == [1, 1]
        other = runtime_module.Runtime(
            runtime.spec,
            runtime.engine,
            runtime.prove,
            runtime.roles,
            transport_factory=runtime.transport_factory,
        )
        assert await other.preflight() == "preflight_ok"
        assert calls == [1, 1, 1]
        await f.sql(
            "ALTER TABLE publication_f6.vk_verify_observation DROP CONSTRAINT vk_verify_observation_slot_check"
        )
        fresh = runtime_module.Runtime(
            runtime.spec,
            runtime.engine,
            runtime.prove,
            runtime.roles,
            transport_factory=runtime.transport_factory,
        )
        assert await fresh.preflight() == "not_admitted"
        assert calls == [1, 1, 1, 1]
        for binding in (
            runtime.roles.provider,
            runtime.roles.photo,
            runtime.roles.community,
            runtime.roles.reader,
        ):
            binding.assert_not_awaited()

    asyncio.run(scenario(cluster, check))


def test_independent_operator_reader(scope):
    lease, collector = scope
    with diag.operation(lease, diag.Op.SAVE, 1):
        diag.mark(diag.Mark.CLIENT)
    stock = diag.StockScope(
        collector.occurrence,
        lease.due,
        lease.attempt.key,
        lease.owner,
        lease.epoch,
        "save",
        1,
        1,
    )
    raw = diag.intent_capsule(
        lease, "save", 1, 1, occurrence=collector.occurrence, invocation=collector.run
    )
    assert (
        diag.correlate_intent_capsule(raw, stock, invocation=collector.run)
        == diag.decode_capsule(raw).records
    )
    assert (
        diag.correlate_intent_capsule(raw, stock, invocation=uuid4())
        == diag.ABSENT_NOT_OBSERVED
    )
    assert (
        diag.correlate_intent_capsule(None, stock, invocation=collector.run)
        == diag.ABSENT_NOT_OBSERVED
    )


def test_optional_operation_setup_and_mark_fail_open(scope, monkeypatch):
    lease, collector = scope

    def broken(*a, **kw):
        raise RuntimeError("synthetic telemetry fault")

    monkeypatch.setattr(diag, "Evidence", broken)
    with diag.operation(lease, diag.Op.SAVE, 1) as record:
        assert record is None
        diag.mark(object())
    assert collector.records == []


def test_pg_split_owner_migration_requires_incumbent(cluster):  # noqa: F811
    import asyncio
    from pathlib import Path

    from sqlalchemy.ext.asyncio import create_async_engine

    from app.publication_queue.vk_queue import (
        diagnostic_catalog_sha,
    )
    from f6_tests.test_vk_durable import scenario

    async def check(f):
        role = "vk_native_incumbent"
        password = uuid4().hex
        await f.sql(f"CREATE ROLE {role} LOGIN NOINHERIT PASSWORD '{password}'")
        incumbent = create_async_engine(
            f.engine.url.set(username=role, password=password),
            hide_parameters=True,
            connect_args={"timeout": 2},
        )
        migration = Path(
            "deploy/catruler-queue/vk-intent-diagnostics-v1.sql"
        ).read_text()
        try:
            schema = (
                Path("app/publication_queue/schema.sql")
                .read_text()
                .split("-- BEGIN VK INTENT DIAGNOSTICS V1")[0]
            )
            async with f.engine.begin() as conn:
                raw = (await conn.get_raw_connection()).driver_connection
                await raw.execute("DROP SCHEMA publication_f6 CASCADE")
                await raw.execute(schema)
            for sql in (
                f"ALTER TABLE publication_f6.event OWNER TO {role}",
                f"ALTER TABLE publication_f6.vk_intent OWNER TO {role}",
                f"ALTER TABLE publication_f6.vk_run OWNER TO {role}",
                f"ALTER FUNCTION publication_f6.vk_seal() OWNER TO {role}",
                f"ALTER SCHEMA publication_f6 OWNER TO {role}",
            ):
                await f.sql(sql)
            with pytest.raises(Exception) as rejected:
                async with f.engine.connect() as conn:
                    raw = (await conn.get_raw_connection()).driver_connection
                    try:
                        await raw.execute(migration)
                    finally:
                        if raw.is_in_transaction():
                            await raw.execute("ROLLBACK")
            assert rejected.value.sqlstate == "42501"
            assert (
                await f.sql(
                    "SELECT to_regclass('publication_f6.vk_verify_observation') IS NULL"
                )
            ).scalar_one() is True
            async with incumbent.connect() as conn:
                raw = (await conn.get_raw_connection()).driver_connection
                await raw.execute(migration)
            async with incumbent.begin() as conn:
                assert (
                    await diagnostic_catalog_sha(conn)
                    == "b8a07de04f855a432affcd6d91f7c3d338397a0d115a5cb9389ce4656febb600"
                )
            assert (
                await f.sql(
                    "SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid='publication_f6.vk_verify_observation'::regclass"
                )
            ).scalar_one() == role
        finally:
            await incumbent.dispose()
            await f.sql(f"REASSIGN OWNED BY {role} TO vk_owner")
            await f.sql(f"DROP OWNED BY {role}")
            await f.sql(f"DROP ROLE {role}")

    asyncio.run(scenario(cluster, check))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "hint", [None, "", "-1", "0", "9" * 30, "NaN", "99999999999999999999"]
)
async def test_bad_parent_hint_skips_observation(hint):
    from tools.catruler_queue_run import _diagnostic_parent_until

    assert _diagnostic_parent_until(hint) is None


@pytest.mark.asyncio
async def test_optional_negative_requires_margin_before_checkout():
    import asyncio
    from time import monotonic_ns

    from app.publication_queue.vk_queue import VKQueue
    from tools.catruler_queue_run import _diagnostic_parent_until

    class X:
        async def __call__(self):
            pytest.fail("must not acquire evidence/DB")

    # Avoid constructing a real engine: only this pure gate is exercised.
    q = object.__new__(VKQueue)
    q.evidence = X()
    for value in (
        None,
        asyncio.get_running_loop().time() - 1,
        asyncio.get_running_loop().time() + 2,
    ):
        q._observation_until = value
        assert not q.observation_slack()
        await q.observe_unmatched(None)
    valid = _diagnostic_parent_until(str(monotonic_ns() + 10_000_000_000))
    assert valid is not None
    q._observation_until = valid
    assert q.observation_slack()
    assert _diagnostic_parent_until(str(monotonic_ns() + 136_000_000_000)) is None


def test_invalid_parent_hint_does_not_change_stock_child_token():
    import subprocess
    import sys
    from time import monotonic_ns

    command = [sys.executable, "-B", "-m", "tools.catruler_queue_run", "run-once"]
    baseline = subprocess.run(command, capture_output=True, timeout=10, check=False)
    assert baseline.stdout == b"not_admitted\n"
    for value in ("invalid", "9" * 30, str(monotonic_ns() + 10_000_000_000)):
        changed = subprocess.run(
            command + ["--vk-diagnostic-parent-deadline-ns", value],
            capture_output=True,
            timeout=10,
            check=False,
        )
        assert (changed.returncode, changed.stdout, changed.stderr) == (
            baseline.returncode,
            baseline.stdout,
            baseline.stderr,
        )


@pytest.mark.asyncio
async def test_inner_timeout_can_only_shorten_parent_observation_budget():
    import asyncio
    from datetime import UTC, datetime

    from app.publication_queue.runtime import Runtime
    from f6_tests.test_queue_supervisor import plans

    legacy, _ = plans(datetime.now(UTC))
    runtime = Runtime(legacy.control, None, None, None)
    observed = []

    async def stock_once(**kwargs):
        observed.append(runtime._diagnostic_observation_until)
        return "accepted_unverified"

    runtime._once = stock_once
    runtime.bind_diagnostic_run(uuid4())
    assert await runtime.once() == "accepted_unverified" and observed[-1] is None
    short = asyncio.get_running_loop().time() + 0.1
    runtime.bind_diagnostic_run(uuid4(), outer_deadline=short)
    assert await runtime.once() == "accepted_unverified" and observed[-1] == short
    longer = asyncio.get_running_loop().time() + 130
    runtime.bind_diagnostic_run(uuid4(), outer_deadline=longer)
    assert await runtime.once() == "accepted_unverified"
    assert asyncio.get_running_loop().time() < observed[-1] < longer


def test_pg_first_temp_read_timeout_persisted_no_replay(cluster):  # noqa: F811
    import asyncio

    import httpx

    from app.core.services.posters.poster import Platform, VKAdapter
    from app.publication_queue.runtime import _GatedTransport
    from app.publication_queue.runtime_vk import BoundVKTransport
    from app.publication_queue.vk_queue import VKQueue
    from app.publication_queue.vk_worker import VKWorker
    from f6_tests.test_vk_durable import scenario

    async def check(f):
        occurrence, invocation = uuid4(), uuid4()
        f.queue = VKQueue(
            f.engine, f.evidence, diagnostic_scope=(occurrence, invocation)
        )
        f.fault = ("upload", 1)

        async def gate():
            return None

        transport = BoundVKTransport(
            7,
            "synthetic-photo",
            "synthetic-wall",
            lambda: _GatedTransport(gate, lambda: httpx.MockTransport(f.serve)),
            lambda: True,
        )
        worker = VKWorker(
            f.queue,
            VKAdapter(
                Platform("vk", "7", "synthetic-wall", "synthetic-photo", True), 30
            ),
            transport,
            f.read,
        )
        try:
            with diag.collect(
                diag.Collector(f.e.target, f.due, occurrence, invocation)
            ):
                assert await worker.send_once(f.due) == "upload_unknown"
        finally:
            await transport.aclose()
        assert f.calls == ["grant", "upload"]
        row = (
            await f.sql(
                "SELECT stage,ordinal,seq,attempt,owner,epoch,diagnostic_reason,diagnostic_v3,wire_started,outcome FROM publication_f6.vk_intent"
            )
        ).one()
        assert (row.stage, row.ordinal, row.seq, row.wire_started, row.outcome) == (
            "temp",
            1,
            1,
            True,
            "unknown",
        )
        stock = diag.StockScope(
            occurrence,
            f.due,
            UUID(str(row.attempt)),
            UUID(str(row.owner)),
            row.epoch,
            "temp",
            1,
            1,
        )
        grant, upload = diag.correlate_intent_capsule(
            row.diagnostic_v3, stock, invocation=invocation
        )
        assert (
            grant.association.op is diag.Op.GRANT
            and upload.association.op is diag.Op.UPLOAD
        )
        assert (
            grant.status == 200
            and upload.failure is diag.Failure.READ_TIMEOUT
            and upload.status == 0
            and upload.marks & diag.Mark.INNER
        )
        assert (
            await f.sql("SELECT count(*) FROM publication_f6.vk_item WHERE saved")
        ).scalar_one() == 0
        assert (
            await f.sql(
                "SELECT dispatch_started,post_id FROM publication_f6.appointment"
            )
        ).one() == (False, None)
        await f.restart()
        assert f.calls == ["grant", "upload"]

    asyncio.run(scenario(cluster, check))
