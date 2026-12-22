"""Operational one-then-nine roster, real PG installer and bounded host glue."""

import asyncio
import socket
from dataclasses import replace
from datetime import UTC, datetime, time, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import text

from app.publication_queue.deployment_resolver import RESOLVER, _provider_token
from app.publication_queue.domain import Evidence, recurring
from app.publication_queue.repository import Queue
from app.publication_queue.runtime import RuntimeDeniedError, RuntimeSpec
from f6_tests.test_vk_durable import cluster, scenario  # noqa: F401
from tools import catruler_queue_supervisor as supervisor
from tools.catruler_queue_install import MOSCOW, Plan, materialize

ACCOUNT = "a" * 32


def plans(now, worker="catruler_test"):
    due = now + timedelta(hours=1)
    control = RuntimeSpec(
        "b" * 40,
        "sha256:" + "c" * 64,
        socket.gethostname(),
        "publication_f6",
        "vk_test",
        worker,
        1,
        "one",
        uuid4(),
        uuid4(),
        7,
        "42",
        ACCOUNT,
        uuid4(),
        due,
        due + timedelta(minutes=2),
        1,
        "photo",
        "wall",
        "reader",
        RESOLVER,
        True,
    )
    slots = recurring(
        "one",
        due.astimezone(MOSCOW).date() + timedelta(days=1),
        3,
        (time(12), time(16), time(20)),
        MOSCOW,
        lead=timedelta(minutes=10),
        window=timedelta(minutes=2),
        predecessor=due,
    )
    pilot = tuple(
        replace(control, occurrence=uuid4(), due=s.due, deadline=s.deadline)
        for s in slots
    )
    return Plan(control, ()), Plan(control, pilot)


@pytest.mark.parametrize(
    "reason", ["wrong_count", "changed_scope", "changed_clock", "wrong_uuid"]
)
def test_roster_shape(reason):
    _, plan = plans(datetime.now(UTC))
    original = plan.run[0]
    change = {
        "wrong_count": tuple(plan.run[:-1]),
        "changed_scope": (replace(original, group=8), *plan.run[1:]),
        "changed_clock": (
            replace(original, due=original.due + timedelta(seconds=1)),
            *plan.run[1:],
        ),
        "wrong_uuid": (
            replace(original, occurrence=plan.control.occurrence),
            *plan.run[1:],
        ),
    }
    with pytest.raises(RuntimeDeniedError):
        Plan(plan.control, change[reason]).validate()


def test_windows_no_catchup_no_extra_appointment():
    control, pilot = plans(datetime.now(UTC))
    assert supervisor.active(control, control.control.prepare_at) == control.control
    assert supervisor.active(control, control.control.deadline) is None
    assert supervisor.active(pilot, control.control.due) is None
    for spec in pilot.run:
        assert (
            supervisor.active(pilot, spec.prepare_at - timedelta(microseconds=1))
            is None
        )
        assert supervisor.active(pilot, spec.prepare_at) == spec
        assert supervisor.active(pilot, spec.deadline) is None
    assert supervisor.active(pilot, pilot.run[-1].due + timedelta(days=4)) is None


@pytest.mark.parametrize("state", ["active", "restart", "missing", "healthy"])
def test_host_attestation_no_default_true(monkeypatch, state):
    control, _ = plans(datetime.now(UTC))
    monkeypatch.setattr(supervisor, "bundle_identity", lambda *args: None)

    def command(argv):
        if argv[0].endswith("timedatectl"):
            return "yes"
        if argv[0].endswith("systemctl"):
            if "list-units" in argv or "list-unit-files" in argv:
                return ""
            if state == "missing":
                return ""
            active = "active" if state == "active" else "inactive"
            return f"LoadState=masked\nActiveState={active}\nUnitFileState=masked"
        return "exited always" if state == "restart" else "exited no"

    monkeypatch.setattr(supervisor, "check_output", command)
    policy = dict(
        legacy_units=["old.timer"],
        legacy_user="synthetic",
        legacy_user_units=[],
        legacy_containers=["old-publisher"],
        restore_generation=1,
        queue_marker="test-marker",
    )
    if state == "healthy":
        supervisor.check_local(control.control, policy, {})
    else:
        with pytest.raises(RuntimeDeniedError):
            supervisor.check_local(control.control, policy, {})


@pytest.mark.parametrize(
    "state", ["confirmed", "unknown", "acl", "marker", "racing", "past"]
)
def test_real_admin_atomic_control_then_nine(cluster, state):  # noqa: F811
    async def check(f):
        _, marker = cluster
        worker = "fixture_" + uuid4().hex
        await f.sql(f"CREATE ROLE {worker} NOLOGIN")
        try:
            await f.sql("DELETE FROM publication_f6.appointment")
            await f.sql(
                "INSERT INTO publication_f6.free_policy VALUES (:account,10)",
                account=ACCOUNT,
            )
            await f.sql(
                "UPDATE publication_f6.target SET free_account=:account,free_model='cf_flux_klein'",
                account=ACCOUNT,
            )
            await f.sql(f"GRANT USAGE ON SCHEMA publication_f6 TO {worker}")
            await f.sql(
                f"GRANT EXECUTE ON FUNCTION publication_f6.claim_policy_limit(text,integer,bigint,boolean,text,text) TO {worker}"
            )
            now = (await f.sql("SELECT clock_timestamp()")).scalar_one()
            control, pilot = plans(now, worker)
            admin = dict(database="vk_test", role="vk_owner", marker=marker)
            if state == "acl":
                await f.sql(f"GRANT UPDATE(epoch) ON publication_f6.target TO {worker}")
            if state == "marker":
                admin["marker"] = "deliberately_wrong_test_marker"
            if state == "past":
                control, _ = plans(now - timedelta(hours=2), worker)
            if state in ("acl", "marker", "past"):
                with pytest.raises(RuntimeDeniedError):
                    await materialize(f.engine, admin, control)
                assert (
                    await f.sql("SELECT count(*) FROM publication_f6.runtime_arm")
                ).scalar_one() == 0
                return

            with pytest.raises(RuntimeDeniedError):
                await materialize(f.engine, admin, pilot)
            if state == "racing":
                assert sorted(
                    await asyncio.gather(
                        materialize(f.engine, admin, control),
                        materialize(f.observer, admin, control),
                    )
                ) == ["already_materialized", "materialized"]
            else:
                assert await materialize(f.engine, admin, control) == "materialized"
            assert await materialize(f.engine, admin, control) == "already_materialized"
            mutation = Plan(replace(control.control, occurrence=uuid4()), ())
            with pytest.raises(RuntimeDeniedError):
                await materialize(f.engine, admin, mutation)
            async with f.engine.begin() as conn:
                await conn.execute(text(f"SET LOCAL ROLE {worker}"))
                evidence = Evidence(
                    "one",
                    1,
                    ACCOUNT,
                    "cf_flux_klein",
                    now + timedelta(hours=1),
                    True,
                    True,
                    7,
                )
                assert await Queue(f.engine)._gate(conn, evidence, now) == 10
            for denied in (
                "UPDATE publication_f6.target SET epoch=2",
                "UPDATE publication_f6.runtime_arm SET enabled=false",
                "UPDATE publication_f6.free_policy SET daily_prep_limit=20",
                "UPDATE publication_f6.appointment SET predecessor=NULL",
                "DELETE FROM publication_f6.appointment",
            ):
                from sqlalchemy.exc import DBAPIError

                with pytest.raises(DBAPIError):
                    async with f.engine.begin() as conn:
                        await conn.execute(text(f"SET LOCAL ROLE {worker}"))
                        await conn.execute(text(denied))
            if state == "unknown":
                await f.sql("UPDATE publication_f6.appointment SET state='unknown'")
                with pytest.raises(RuntimeDeniedError):
                    await materialize(f.engine, admin, pilot)
                return
            # This installer test seeds the independently proven control state;
            # actual-provider/VK queue confirmation is covered by literal runtime tests.
            await f.sql(
                """
                UPDATE publication_f6.appointment SET
                state='confirmed',caption='synthetic established result',
                frames=ARRAY['a'::bytea,'b'::bytea,'c'::bytea,'d'::bytea],
                frame_hashes=ARRAY(SELECT encode(sha256(convert_to(i,'UTF8')),'hex')
                                   FROM unnest(ARRAY['a','b','c','d']) i),
                accepted_at=clock_timestamp(),wall_group_id=7,post_id=42
            """
            )
            assert await materialize(f.engine, admin, pilot) == "materialized"
            assert await materialize(f.engine, admin, pilot) == "already_materialized"
            rows = (
                await f.sql(
                    """
                SELECT a.due,a.plan_hash,p.predecessor
                FROM publication_f6.appointment p JOIN publication_f6.runtime_arm a USING (target,due)
                ORDER BY a.due
            """
                )
            ).all()
            assert [tuple(row) for row in rows] == [
                (s.due, s.plan_hash(), p.predecessor) for s, p in pilot.rows()
            ]
            with pytest.raises(RuntimeDeniedError):
                await materialize(f.engine, admin, control)
        finally:
            await f.sql(f"DROP OWNED BY {worker}")
            await f.sql(f"DROP ROLE {worker}")

    asyncio.run(scenario(cluster, check))


def test_provider_parser_exact_account_and_no_shell():
    token = b"A" * 23
    raw = (
        b"CLOUDFLARE_API_TOKEN="
        + token
        + b"\nCLOUDFLARE_ACCOUNT_ID="
        + ACCOUNT.encode()
        + b"\n"
    )
    assert _provider_token(raw, ACCOUNT) == token.decode()
    with pytest.raises(RuntimeDeniedError):
        _provider_token(raw, "3" * 32)
    with pytest.raises(ValueError):
        _provider_token(raw + raw, ACCOUNT)
    with pytest.raises(RuntimeDeniedError):
        _provider_token(raw.replace(token, b"$(echo secret)"), ACCOUNT)


@pytest.mark.parametrize(
    "reason", ["timeout", "stop", "typed_result", "unexpected_output", "preflight"]
)
def test_bounded_child_and_safe_observation(reason):
    import subprocess
    import threading

    stopped = threading.Event()
    calls = []

    class Child:
        def communicate(self, timeout):
            assert timeout == 1
            if reason == "typed_result":
                return "unknown\n", ""
            if reason == "preflight":
                return "preflight_ok\n", ""
            if reason == "unexpected_output":
                return "hypothetical sensitive diagnostic", ""
            calls.append("poll")
            if reason == "stop":
                stopped.set()
            raise subprocess.TimeoutExpired("synthetic", timeout)

        def terminate(self):
            calls.append("terminate")

        def wait(self, timeout):
            assert timeout == 3
            if calls[-1] == "terminate":
                raise subprocess.TimeoutExpired("synthetic", timeout)

        def kill(self):
            calls.append("kill")

    result = supervisor.child_status(
        Child(), budget=2, stop=stopped, preflight=reason == "preflight"
    )
    if reason in ("timeout", "stop"):
        assert result == "interrupted"
        assert calls == ["poll"] * (2 if reason == "timeout" else 1) + [
            "terminate",
            "kill",
        ]
    else:
        assert (
            result
            == {
                "typed_result": "unknown",
                "preflight": "preflight_ok",
                "unexpected_output": "not_admitted",
            }[reason]
        )
        assert not calls


def test_standalone_preflight_opens_only_queue_db_handle(monkeypatch):
    from contextlib import ExitStack

    now = datetime.now(UTC)
    plan, _ = plans(now)
    attempted = []

    def config(path, *args):
        attempted.append(path.name)
        if path.name == "local.json":
            return dict(queue_marker="marker", restore_generation=1)
        if path.name == "bundle.json":
            return {}
        if path.name == "roles.json":
            return {
                "queue_db": {"marker": "marker", "password_fd": "queue-password"},
                "app_db": {"password_fd": "app-password"},
                "reader": {"token_fd": "reader"},
                "photo": {"path": "/not-opened"},
                "provider": {"source": "existing-cloudflare-env", "dev": 1, "ino": 2},
                "community_key_fd": "community-key",
            }
        raise AssertionError("preflight tried to load an operational source")

    def role(ref, stack):
        assert ref == "queue-password"
        attempted.append(ref)
        return 42

    def unexpected(*args):
        raise AssertionError("opened an operational credential")

    monkeypatch.setattr(supervisor, "check_local", lambda *_: None)
    monkeypatch.setattr(supervisor, "read_json", config)
    monkeypatch.setattr(supervisor, "_role", role)
    monkeypatch.setattr(supervisor, "open_fd", unexpected)
    monkeypatch.setattr(supervisor, "_known_provider_env", unexpected)
    with ExitStack() as stack:
        payload, fds = supervisor._provision(plan.control, stack, now, preflight=True)
    assert attempted == ["local.json", "bundle.json", "roles.json", "queue-password"]
    assert fds == {42}
    assert payload["app_db"]["password_fd"] is None
    assert payload["provider"]["token_fd"] is None
    assert payload["reader"]["token_fd"] is None
    assert payload["community_key_fd"] is None
    assert payload["provider"]["direct_workers_ai"] is False
