"""Exact DB-only preparation claims on disposable PG16; no wire or secrets."""

import asyncio
import os
import socket
import subprocess
import sys
from contextlib import ExitStack, asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.publication_queue.child_protocol import (
    PrepTicket,
    decode_status,
    read_prep_ticket,
    send_prep_ticket,
)
from app.publication_queue.domain import Evidence
from app.publication_queue.repository import Queue
from f6_tests.test_queue_supervisor import ACCOUNT, plans
from f6_tests.test_vk_durable import cluster, scenario  # noqa: F401
from tools import catruler_queue_supervisor as supervisor


async def install(f, now, role, *, used=3, due=None, target="one"):
    spec = plans(now, role)[0].control
    due = due or now + timedelta(minutes=4)
    spec = replace(
        spec,
        target=target,
        group=7 if target == "one" else 8,
        due=due,
        deadline=due + timedelta(minutes=1),
    )
    if target == "one":
        await f.sql("DELETE FROM publication_f6.appointment")
        await f.sql(
            "INSERT INTO publication_f6.free_policy VALUES (:account,4)",
            account=ACCOUNT,
        )
        await f.sql(
            """UPDATE publication_f6.target
                       SET free_account=:account,free_model='cf_flux_klein'""",
            account=ACCOUNT,
        )
        if used:
            await f.sql(
                "INSERT INTO publication_f6.prep_budget VALUES (:account,:day,:used)",
                account=ACCOUNT,
                day=now.date(),
                used=used,
            )
    else:
        await f.sql(
            """INSERT INTO publication_f6.target
            VALUES (:target,1,false,true,true,true,:account,'cf_flux_klein',8)""",
            target=target,
            account=ACCOUNT,
        )
    await f.sql(
        """INSERT INTO publication_f6.appointment(target,due,prepare_at,deadline)
                   VALUES (:target,:due,:prep,:end)""",
        target=target,
        due=due,
        prep=spec.prepare_at,
        end=spec.deadline,
    )
    await f.sql(
        "INSERT INTO publication_f6.runtime_arm VALUES (:target,:due,:plan,true)",
        target=target,
        due=due,
        plan=spec.plan_hash(),
    )
    await f.sql(
        "INSERT INTO publication_f6.event(target,due,at,kind) VALUES (:target,:due,:now,'scheduled')",
        target=target,
        due=due,
        now=now,
    )
    e = Evidence(target, 1, ACCOUNT, "cf_flux_klein", due, True, True, spec.group)
    return spec, e


@asynccontextmanager
async def narrow_workers(f):
    role = "claim_" + uuid4().hex
    password = uuid4().hex
    await f.sql(f"CREATE ROLE {role} LOGIN NOINHERIT PASSWORD '{password}'")
    first = second = None
    try:
        # Exact privileges from existing production runbook (subset used here).
        for statement in (
            f"GRANT CONNECT ON DATABASE vk_test TO {role}",
            f"GRANT USAGE ON SCHEMA publication_f6 TO {role}",
            f"GRANT SELECT ON ALL TABLES IN SCHEMA publication_f6 TO {role}",
            f"GRANT EXECUTE ON FUNCTION publication_f6.claim_policy_limit(text,integer,bigint,boolean,text,text) TO {role}",
            f"GRANT INSERT,UPDATE ON publication_f6.prep_budget TO {role}",
            f"GRANT INSERT ON publication_f6.event TO {role}",
            f"GRANT USAGE ON ALL SEQUENCES IN SCHEMA publication_f6 TO {role}",
            f"""GRANT UPDATE(state,owner,epoch,wall_group_id,lease_until,prep_attempts,prepare_started)
                         ON publication_f6.appointment TO {role}""",
        ):
            await f.sql(statement)
        wire = f.engine.url.set(username=role, password=password)
        first = create_async_engine(
            wire, hide_parameters=True, connect_args={"timeout": 3}
        )
        second = create_async_engine(
            wire, hide_parameters=True, connect_args={"timeout": 3}
        )
        async with first.connect() as a, second.connect() as b:

            def identity(conn):
                return conn.execute(
                    text("SELECT current_user,session_user,pg_backend_pid()")
                )

            ia, ib = (await identity(a)).one(), (await identity(b)).one()
            assert ia[:2] == ib[:2] == (role, role) and ia[2] != ib[2]
            for conn in (a, b):
                restricted = (
                    await conn.execute(
                        text(
                            """
                    SELECT has_table_privilege('publication_f6.runtime_arm','UPDATE'),
                           has_table_privilege('publication_f6.target','UPDATE'),
                           has_table_privilege('publication_f6.appointment','INSERT'),
                           has_column_privilege('publication_f6.appointment','due','UPDATE')
                """
                        )
                    )
                ).one()
                assert restricted == (False, False, False, False)
        yield role, first, second
    finally:
        if first is not None:
            await first.dispose()
        if second is not None:
            await second.dispose()
        await f.sql(f"DROP OWNED BY {role}")
        await f.sql(f"DROP ROLE {role}")


async def state(f):
    return [
        (await f.sql(f"SELECT * FROM publication_f6.{table}")).all()
        for table in (
            "appointment",
            "prep_budget",
            "event",
            "generation_item",
            "vk_intent",
        )
    ]


@pytest.mark.parametrize("used", [3, 4])
def test_exact_admission_real_worker_cap(cluster, used):  # noqa: F811
    async def check(f):
        async with narrow_workers(f) as (role, first, second):
            now = (await f.sql("SELECT clock_timestamp()")).scalar_one()
            spec, evidence = await install(f, now, role, used=used)
            before = await state(f)
            result, ticket = await Queue(first).claim_pending_prep(spec, evidence)
            assert type(ticket) is PrepTicket and ticket.day == now.date()
            if used == 4:
                assert result == "prep_budget_exhausted" and ticket.owner is None
                assert await state(f) == before
                return
            assert result == "prep_claimed" and ticket.owner is not None
            assert await Queue(second).current_pending_prep_claim(
                spec, evidence, ticket
            )
            assert not await Queue(second).current_pending_prep_claim(
                spec, evidence, replace(ticket, owner=uuid4())
            )
            assert not await Queue(second).current_pending_prep_claim(
                spec,
                evidence,
                replace(ticket, lease=ticket.lease - timedelta(seconds=1)),
            )
            actual = await state(f)
            assert actual[1][0].used == 4
            assert len(actual[2]) == 2 and actual[2][-1].kind == "preparing"
            assert not actual[3] and not actual[4]
            assert await Queue(second).claim_pending_prep(spec, evidence) == (
                "prep_unresolved",
                None,
            )
            assert await state(f) == actual

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize("same", [False, True])
def test_actual_session_race_one_debit(cluster, same):  # noqa: F811
    async def check(f):
        async with narrow_workers(f) as (role, first, second):
            now = (await f.sql("SELECT clock_timestamp()")).scalar_one()
            s1, e1 = await install(f, now, role)
            s2, e2 = (s1, e1) if same else await install(f, now, role, target="two")
            first_out, second_out = await asyncio.gather(
                Queue(first).claim_pending_prep(s1, e1),
                Queue(second).claim_pending_prep(s2, e2),
            )
            assert [first_out[0], second_out[0]].count("prep_claimed") == 1
            other = next(r for r in (first_out, second_out) if r[0] != "prep_claimed")
            assert other[0] in (
                ("prep_busy", "prep_unresolved") if same else ("prep_budget_exhausted",)
            )
            assert (
                await f.sql("SELECT used FROM publication_f6.prep_budget")
            ).scalar_one() == 4
            assert (
                await f.sql(
                    "SELECT count(*) FROM publication_f6.event WHERE kind='preparing'"
                )
            ).scalar_one() == 1

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize("fault", ["event_rollback", "ack_after_server_commit"])
def test_failed_boundary_no_partial_debit_or_repeat(cluster, fault):  # noqa: F811
    async def check(f):
        async with narrow_workers(f) as (role, first, second):
            now = (await f.sql("SELECT clock_timestamp()")).scalar_one()
            spec, evidence = await install(f, now, role)
            before = await state(f)
            if fault == "event_rollback":
                await f.sql(
                    """
                  CREATE FUNCTION publication_f6.fixture_abort_preparing() RETURNS trigger
                   LANGUAGE plpgsql AS $$ BEGIN
                   IF NEW.kind='preparing' THEN RAISE EXCEPTION 'synthetic rollback'; END IF;
                   RETURN NEW; END $$"""
                )
                await f.sql(
                    """CREATE TRIGGER fixture_abort_preparing BEFORE INSERT
                   ON publication_f6.event FOR EACH ROW EXECUTE FUNCTION
                   publication_f6.fixture_abort_preparing()"""
                )
                assert await Queue(first).claim_pending_prep(spec, evidence) == (
                    "prep_unresolved",
                    None,
                )
                assert await state(f) == before
                await f.sql(
                    "DROP TRIGGER fixture_abort_preparing ON publication_f6.event"
                )
                assert (await Queue(second).claim_pending_prep(spec, evidence))[
                    0
                ] == "prep_claimed"
            else:

                class LostAfterCommit:
                    echo = first.echo
                    sync_engine = first.sync_engine

                    @asynccontextmanager
                    async def begin(self):
                        async with first.begin() as conn:
                            yield conn
                        after = await state(f)  # independent physical observer
                        assert after[1][0].used == 4
                        assert after[0][0].state == "preparing"
                        raise ConnectionError(
                            "synthetic delivery of known server commit result lost"
                        )

                with pytest.raises(ConnectionError):
                    await Queue(LostAfterCommit()).claim_pending_prep(spec, evidence)
                assert await Queue(second).claim_pending_prep(spec, evidence) == (
                    "prep_unresolved",
                    None,
                )
                assert (
                    await f.sql("SELECT used FROM publication_f6.prep_budget")
                ).scalar_one() == 4

    asyncio.run(scenario(cluster, check))


def test_fixed_utc_boundary_on_real_transaction(cluster):  # noqa: F811
    async def check(f):
        async with narrow_workers(f) as (role, first, second):
            # Real PG timestamptz parsing; only the queue's explicit fixture clock
            # is fixed, never the system or server clock.
            before, after = (
                await f.sql(
                    """
              SELECT timestamptz '2031-02-01 23:59:58+00', timestamptz '2031-02-02 00:00:02+00'
            """
                )
            ).one()
            spec, evidence = await install(
                f, before, role, used=4, due=after + timedelta(minutes=3)
            )
            claim1 = await Queue(
                first, fixture_clock=lambda: before
            ).claim_pending_prep(spec, evidence)
            assert (
                claim1[0] == "prep_budget_exhausted" and claim1[1].day == before.date()
            )
            claim2 = await Queue(
                second, fixture_clock=lambda: after
            ).claim_pending_prep(spec, evidence)
            assert claim2[0] == "prep_claimed" and claim2[1].day == after.date()
            assert (
                await f.sql(
                    "SELECT utc_day,used FROM publication_f6.prep_budget ORDER BY utc_day"
                )
            ).all() == [
                (before.date(), 4),
                (after.date(), 1),
            ]

    asyncio.run(scenario(cluster, check))


@pytest.mark.parametrize(
    "bad", ["duplicate", "truncated", "oversize", "stale", "reused", "positive_rc1"]
)
def test_private_receipt_strict_envelope(bad):
    due = datetime.now(UTC)
    spec = plans(due)[0].control
    expected = PrepTicket(
        spec.plan_hash(), due.date(), uuid4(), due + timedelta(minutes=1)
    )
    if bad == "positive_rc1":
        assert (
            decode_status("prepare-claim", b"prep_claimed\n", 1) == "child_unresolved"
        )
        return
    parent, child = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    with parent, child:
        good = expected.encode()
        if bad == "reused":
            send_prep_ticket(parent, expected)
            assert read_prep_ticket(child) == expected
            with pytest.raises(ValueError):
                read_prep_ticket(child)
        else:
            if bad == "duplicate":
                parent.send(good)
            payload = {
                "duplicate": good,
                "truncated": good[:-1],
                "oversize": b"x" * 500,
                "stale": replace(expected, lease=due - timedelta(days=1)).encode(),
            }[bad]
            parent.send(payload)
            parent.shutdown(socket.SHUT_WR)
            if bad == "stale":
                assert read_prep_ticket(child).lease < spec.prepare_at
            else:
                with pytest.raises(ValueError):
                    read_prep_ticket(child)


@pytest.mark.parametrize(
    "branch",
    ["capped", "busy", "ack_loss", "marker_existing", "verify_denied", "committed"],
)
def test_supervisor_no_marker_credential_or_child_before_exact_claim(
    monkeypatch, branch
):
    now = datetime.now(UTC)
    spec = replace(
        plans(now)[0].control,
        due=now + timedelta(minutes=1),
        deadline=now + timedelta(minutes=2),
    )
    ack = PrepTicket(spec.plan_hash(), now.date(), uuid4(), spec.due)
    cap = PrepTicket(spec.plan_hash(), now.date())
    events = []
    monkeypatch.setattr(supervisor, "read_json", lambda *a: {"billing_evidence": {}})
    monkeypatch.setattr(
        supervisor, "_billing_marker_absent", lambda _: branch != "marker_existing"
    )

    def provision(*_, preflight=False, **__):
        events.append("queue_only" if preflight else "credential")
        if not preflight:
            assert branch == "committed"
        return {}, set()

    def child(*_, ticket=None, fence=None):
        mode = _[-1]
        events.append(mode)
        if mode == "prepare-claim":
            return {
                "capped": cap,
                "busy": "prep_busy",
                "ack_loss": "prep_unresolved",
            }.get(branch, ack)
        if mode == "prepare-preflight":
            return "standby"  # already READY despite prior Billing marker
        if mode == "prepare-verify":
            assert ticket is ack
            return (
                "prep_unresolved" if branch == "verify_denied" else "prep_claim_current"
            )
        assert branch == "committed" and ticket is ack
        return "ready"

    def billing(_):
        assert branch == "committed"
        events.append("billing_marker")
        return True

    monkeypatch.setattr(supervisor, "_provision", provision)
    monkeypatch.setattr(supervisor, "_run_child", child)
    monkeypatch.setattr(supervisor, "_check_effect_fence", lambda _: None)
    monkeypatch.setattr(supervisor, "_claim_billing", billing)
    expected = {
        "capped": cap,
        "busy": "prep_busy",
        "ack_loss": "prep_unresolved",
        "marker_existing": "standby",
        "verify_denied": "prep_unresolved",
        "committed": "ready",
    }
    assert supervisor.run_tick(spec) == expected[branch]
    if branch == "committed":
        assert events == [
            "queue_only",
            "prepare-claim",
            "prepare-verify",
            "billing_marker",
            "credential",
            "prepare-run",
        ]
    else:
        assert not set(events) & {"credential", "billing_marker", "prepare-run"}


@pytest.mark.parametrize(
    "mode",
    ["positive", "cap", "truncated", "duplicate", "wrong_plan", "wrong_rc", "signal"],
)
def test_claim_child_actual_process_private_fd(monkeypatch, mode):
    now = datetime.now(UTC)
    spec = replace(
        plans(now)[0].control,
        due=now + timedelta(minutes=1),
        deadline=now + timedelta(minutes=2),
    )
    ack = PrepTicket(spec.plan_hash(), now.date(), uuid4(), spec.due)
    cap = PrepTicket(spec.plan_hash(), now.date())
    expected = cap if mode == "cap" else ack
    record = (
        replace(ack, plan="0" * 64) if mode == "wrong_plan" else expected
    ).encode()
    if mode == "truncated":
        record = record[:-1]
    status = "prep_budget_exhausted" if mode == "cap" else "prep_claimed"
    code = 1 if mode in ("cap", "wrong_rc") else 0
    script = """
import os, signal, socket, sys
fd = int(sys.argv[1])
raw = bytes.fromhex(sys.argv[2])
with socket.socket(fileno=fd) as peer:
    peer.send(raw)
    if sys.argv[3] == 'duplicate':
        peer.send(raw)
    peer.shutdown(socket.SHUT_WR)
print(sys.argv[4], flush=True)
if sys.argv[3] == 'signal':
    os.kill(os.getpid(), signal.SIGKILL)
raise SystemExit(int(sys.argv[5]))
"""
    actual_popen = subprocess.Popen

    def spawn(argv, **kwargs):
        assert argv[-2] == "--claim-fd"
        assert int(argv[-1]) in kwargs["pass_fds"]
        for key in ("user", "group", "extra_groups"):
            kwargs.pop(key)  # real subprocess keeps the fixture user's own UID
        return actual_popen(
            [
                sys.executable,
                "-B",
                "-c",
                script,
                argv[-1],
                record.hex(),
                mode,
                status,
                str(code),
            ],
            **kwargs,
        )

    monkeypatch.setattr(supervisor.subprocess, "Popen", spawn)
    monkeypatch.setattr(
        supervisor.pwd, "getpwnam", lambda _: SimpleNamespace(pw_uid=1000, pw_gid=1000)
    )

    def descriptor(_, stack):
        fd = os.open("/dev/null", os.O_RDONLY)
        stack.callback(os.close, fd)
        return fd

    monkeypatch.setattr(supervisor, "_descriptor", descriptor)
    monkeypatch.setattr(supervisor, "BUNDLE", None)
    monkeypatch.setattr(supervisor, "_check_effect_fence", lambda _: None)
    fixture_fence = SimpleNamespace(
        reserve=lambda raw: os.open("/dev/null", os.O_RDONLY),
        clear=lambda fd, raw: None,
        _record_matches=lambda fd, raw: None,
    )
    with ExitStack() as stack:
        actual = supervisor._run_child(
            spec, stack, {}, set(), "prepare-claim", fence=fixture_fence
        )
    if mode in ("positive", "cap"):
        assert actual == expected
    else:
        assert actual in ("prep_unresolved", "child_unresolved")
