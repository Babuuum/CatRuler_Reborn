"""Operational one-then-nine roster, real PG installer and bounded host glue."""

import asyncio
import socket
from dataclasses import replace
from datetime import UTC, datetime, time, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from sqlalchemy import text

from app.publication_queue.child_protocol import PrepTicket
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


@pytest.mark.parametrize(
    "state",
    [
        "active",
        "restart",
        "missing",
        "healthy",
        "legacy_file",
        "legacy_loaded",
        "manager_down",
    ],
)
def test_host_attestation_no_default_true(monkeypatch, state):
    control, _ = plans(datetime.now(UTC))
    monkeypatch.setattr(supervisor, "bundle_identity", lambda *args: None)

    def command(argv):
        if argv[0].endswith("timedatectl"):
            return "yes"
        if argv[0].endswith("systemctl"):
            if "list-units" in argv or "list-unit-files" in argv:
                # Model systemd's healthy exit 1 if a caller sends filters.
                if any("*" in arg for arg in argv):
                    raise supervisor.subprocess.CalledProcessError(1, argv, output="")
                if state == "manager_down":
                    raise supervisor.subprocess.CalledProcessError(1, argv, output="")
                if state == "legacy_file" and "list-unit-files" in argv:
                    return "catruler-unknown.timer disabled -"
                if state == "legacy_loaded" and "list-units" in argv:
                    return (
                        "catruler-template@extra.service loaded active running Legacy"
                    )
                return "unrelated.service disabled -"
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
        with pytest.raises(
            supervisor.subprocess.CalledProcessError
            if state == "manager_down"
            else RuntimeDeniedError
        ):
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
            await f.sql(
                f"GRANT SELECT ON publication_f6.retired_control,publication_f6.retired_control_valid TO {worker}"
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
    ("mode", "program", "expected"),
    [
        ("run-once", "import sys; print('unknown'); sys.exit(1)", "unknown"),
        ("preflight", "print('preflight_ok')", "preflight_ok"),
        ("run-once", "import sys; print('confirmed'); sys.exit(7)", "child_unresolved"),
        (
            "run-once",
            "import os,signal; print('confirmed',flush=True); os.kill(os.getpid(),signal.SIGKILL)",
            "child_unresolved",
        ),
        ("run-once", "print('confirmed\n')", "child_unresolved"),
        ("run-once", "print('confirmed ' )", "child_unresolved"),
        ("run-once", "print('x'*4000)", "child_unresolved"),
        ("run-once", "print('preflight_ok')", "child_unresolved"),
        (
            "run-once",
            "import time; print('confirmed',flush=True); time.sleep(20)",
            "interrupted",
        ),
        ("prepare-preflight", "print('standby')", "standby"),
    ],
)
def test_bounded_child_and_safe_observation(mode, program, expected):
    import subprocess
    import sys
    import threading

    with subprocess.Popen(
        [sys.executable, "-I", "-B", "-c", program],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        stdin=subprocess.DEVNULL,
    ) as proc:
        assert (
            supervisor.child_status(proc, budget=0.8, stop=threading.Event(), mode=mode)
            == expected
        )
        assert proc.poll() is not None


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


@pytest.mark.parametrize("verdict", ["not_admitted", "prep_claimed"])
def test_billing_fd_only_after_child_preparation_gate(monkeypatch, verdict):
    plan, _ = plans(datetime.now(UTC))
    due = datetime.now(UTC) + timedelta(minutes=1)
    spec = replace(plan.control, due=due, deadline=due + timedelta(minutes=2))
    events = []
    config = {"billing_evidence": {"mode": "free_inferred_no_subscription"}}

    monkeypatch.setattr(supervisor, "read_json", lambda *args: config)

    def provision(
        spec, stack, now, *, preflight=False, role_record=None, billing_admitted=False
    ):
        assert role_record is config
        events.append(("provision", preflight, billing_admitted))
        if billing_admitted:
            assert verdict == "prep_claimed"
            return {}, {41, 42}
        return {}, {41}

    ticket = PrepTicket(spec.plan_hash(), datetime.now(UTC).date(), uuid4(), due)

    def child(spec, stack, payload, fds, mode, *, ticket=None, fence=None):
        events.append(("child", mode, fds))
        if mode == "prepare-claim":
            return claim_ticket if verdict == "prep_claimed" else verdict
        assert ticket is claim_ticket
        return "prep_claim_current" if mode == "prepare-verify" else "ready"

    claim_ticket = ticket
    monkeypatch.setattr(supervisor, "_billing_marker_absent", lambda _: True)
    monkeypatch.setattr(supervisor, "_provision", provision)
    monkeypatch.setattr(supervisor, "_run_child", child)
    monkeypatch.setattr(supervisor, "_check_effect_fence", lambda _: None)

    def billing(_):
        events.append(("billing_marker",))
        return True

    monkeypatch.setattr(supervisor, "_claim_billing", billing)
    assert supervisor.run_tick(spec) == (
        "ready" if verdict == "prep_claimed" else verdict
    )
    assert events[:2] == [
        ("provision", True, False),
        ("child", "prepare-claim", {41}),
    ]
    assert events[2:] == (
        [
            ("child", "prepare-verify", {41}),
            ("billing_marker",),
            ("provision", False, True),
            ("child", "prepare-run", {41, 42}),
        ]
        if verdict == "prep_claimed"
        else []
    )


def test_billing_receipt_survives_restart_and_rejects_wrong_identity(
    tmp_path, monkeypatch
):
    import json
    from types import SimpleNamespace

    plan, _ = plans(datetime.now(UTC))
    spec = plan.control
    state = tmp_path / "billing"
    state.mkdir(mode=0o700)
    original_fstat, original_lstat = supervisor.os.fstat, type(state).lstat

    def fake_owner(stat_result):
        return SimpleNamespace(
            **{
                key: (0 if key == "st_uid" else getattr(stat_result, key))
                for key in (
                    "st_uid",
                    "st_mode",
                    "st_dev",
                    "st_ino",
                    "st_nlink",
                    "st_size",
                    "st_ctime_ns",
                    "st_mtime_ns",
                )
            }
        )

    monkeypatch.setattr(supervisor, "BILLING_STATE", state)
    monkeypatch.setattr(supervisor, "protected_path", lambda path: path)
    monkeypatch.setattr(
        supervisor.os, "fstat", lambda fd: fake_owner(original_fstat(fd))
    )
    monkeypatch.setattr(
        type(state),
        "lstat",
        lambda path: (
            fake_owner(original_lstat(path)) if path == state else original_lstat(path)
        ),
    )
    assert supervisor._claim_billing(spec)
    assert not supervisor._claim_billing(spec)  # same on-disk state, no memory needed
    different = replace(spec, occurrence=uuid4())
    assert supervisor._claim_billing(different)
    receipt = state / f"billing-{spec.plan_hash()}.json"
    contents = json.loads(receipt.read_text())
    assert contents["occurrence"] == str(spec.occurrence)
    receipt.write_text(json.dumps(contents | {"occurrence": str(different.occurrence)}))
    with pytest.raises(RuntimeDeniedError):
        supervisor._claim_billing(spec)
    receipt.unlink()
    receipt.symlink_to(state / f"billing-{different.plan_hash()}.json")
    with pytest.raises(OSError):
        supervisor._claim_billing(spec)
    state.chmod(0o755)
    with pytest.raises(RuntimeDeniedError):
        supervisor._claim_billing(different)


@pytest.mark.parametrize(
    "worker,proof,expected",
    [
        ("confirmed", "confirmed", "confirmed"),
        ("confirmed", "confirmed_unverified", "confirmed_unverified"),
        ("confirmed", "accepted_unverified", "accepted_unverified"),
        ("confirmed", "not_admitted", "child_unresolved"),
        ("confirmed_unverified", None, "confirmed_unverified"),
        ("accepted_unverified", None, "accepted_unverified"),
    ],
)
def test_publish_stage_never_checks_or_opens_billing_receipt(
    monkeypatch, worker, proof, expected
):
    plan, _ = plans(datetime.now(UTC) - timedelta(hours=1))
    conf = {"billing_evidence": {"mode": "free_inferred_no_subscription"}}
    monkeypatch.setattr(supervisor, "read_json", lambda *args: conf)

    def prevent(*args):
        pytest.fail("publication stage tried to use a Billing receipt")

    def provision(
        spec, stack, now, *, preflight=False, role_record=None, billing_admitted=False
    ):
        assert not billing_admitted and role_record is conf
        return {}, {41} if not preflight else {43}

    child_modes = []

    def child(spec, stack, payload, fds, mode, *, fence=None):
        assert (mode, fds) in (("run-once", {41}), ("publication-proof", {43}))
        child_modes.append(mode)
        return worker if mode == "run-once" else proof

    monkeypatch.setattr(supervisor, "_claim_billing", prevent)
    monkeypatch.setattr(supervisor, "_provision", provision)
    monkeypatch.setattr(supervisor, "_run_child", child)
    monkeypatch.setattr(supervisor, "_check_effect_fence", lambda _: None)
    assert supervisor.run_tick(plan.control) == expected
    assert child_modes == ["run-once"] + (["publication-proof"] if proof else [])


@pytest.mark.parametrize("mode", ["run-once", "tick", "publication-proof"])
@pytest.mark.parametrize("status", ["confirmed_unverified", "accepted_unverified"])
def test_negative_publication_ipc(mode, status):
    from app.publication_queue.child_protocol import decode_status, exit_code

    output = f"{status}\n".encode()
    assert exit_code(mode, status) == 1
    assert decode_status(mode, output, 1) == status
    assert decode_status(mode, output, 0) == "child_unresolved"
    assert decode_status(mode, output * 2, 1) == "child_unresolved"
    assert decode_status(mode, b"confirmed\n", 1) == "child_unresolved"
    assert status in supervisor._TERMINAL


@pytest.mark.parametrize("negative", ["confirmed_unverified", "accepted_unverified"])
def test_admin_negative_publication_recovery_and_expiry(
    monkeypatch, tmp_path, capsys, negative
):
    now = datetime.now(UTC)
    plan, _ = plans(now - timedelta(hours=2))
    (tmp_path / "admin-prep.json").touch()
    monkeypatch.setattr(supervisor, "CONFIG", tmp_path)
    monkeypatch.setattr(supervisor, "STATE", tmp_path)
    monkeypatch.setattr(supervisor, "protected_path", lambda path: path)
    orig_fstat = supervisor.os.fstat

    def lock_stat(fd):
        info = orig_fstat(fd)
        return SimpleNamespace(st_mode=info.st_mode, st_nlink=info.st_nlink, st_uid=0)

    monkeypatch.setattr(supervisor.os, "fstat", lock_stat)
    monkeypatch.setattr(supervisor, "open_fd", lambda *_: None)
    monkeypatch.setattr(supervisor, "load_plan", lambda _: plan)
    monkeypatch.setattr(supervisor, "read_json", lambda *_: {})
    monkeypatch.setattr(supervisor, "_admin_scope", lambda *_: object())
    monkeypatch.setattr(supervisor, "_check_effect_fence", lambda _: None)
    monkeypatch.setattr(supervisor, "_effect_fence", MagicMock())
    monkeypatch.setattr(supervisor, "_control_receipt", lambda *_: True)
    monkeypatch.setattr(supervisor, "_provision", lambda *_, **kw: ({}, ()))
    proof_child = MagicMock(return_value=negative)
    monkeypatch.setattr(supervisor, "_run_child", proof_child)
    denied = MagicMock(side_effect=AssertionError("unexpected child"))
    monkeypatch.setattr(supervisor, "run_expired", denied)

    assert supervisor.run_tick(plan.control) == negative
    assert proof_child.call_args.args[-1] == "publication-proof"
    proof_child.reset_mock()
    monkeypatch.setattr(supervisor, "run_tick", denied)
    monkeypatch.setattr(supervisor, "_STOP", MagicMock(is_set=lambda: False))
    assert supervisor.serve(clock=lambda: now) == supervisor._HALT
    assert proof_child.call_count == 1
    assert proof_child.call_args.args[-1] == "publication-proof"
    assert capsys.readouterr().out == f"{plan.control.due.isoformat()} {negative}\n"
    denied.assert_not_called()


@pytest.mark.parametrize("admin", [False, True], ids=["ordinary", "admin"])
@pytest.mark.parametrize("negative", ["confirmed_unverified", "accepted_unverified"])
def test_active_negative_publication_skips_expiry(
    monkeypatch, tmp_path, capsys, admin, negative
):
    control, pilot = plans(datetime.now(UTC))
    plan = control if admin else pilot
    active = control.control if admin else pilot.run[0]
    successor = pilot.run[1]
    if admin:
        (tmp_path / "admin-prep.json").touch()
    monkeypatch.setattr(supervisor, "CONFIG", tmp_path)
    monkeypatch.setattr(supervisor, "STATE", tmp_path)
    monkeypatch.setattr(supervisor, "protected_path", lambda path: path)
    orig_fstat = supervisor.os.fstat

    def lock_stat(fd):
        info = orig_fstat(fd)
        return SimpleNamespace(st_mode=info.st_mode, st_nlink=info.st_nlink, st_uid=0)

    monkeypatch.setattr(supervisor.os, "fstat", lock_stat)
    monkeypatch.setattr(supervisor, "open_fd", lambda *_: None)
    monkeypatch.setattr(supervisor, "load_plan", lambda _: plan)
    monkeypatch.setattr(supervisor, "read_json", lambda *_: {})
    monkeypatch.setattr(
        supervisor, "_admin_scope", lambda *_: object() if admin else None
    )
    monkeypatch.setattr(supervisor, "_check_effect_fence", lambda _: None)
    monkeypatch.setattr(supervisor, "_effect_fence", MagicMock())
    monkeypatch.setattr(supervisor, "_control_receipt", lambda *_: True)
    monkeypatch.setattr(supervisor, "_provision", lambda *_, **kw: ({}, ()))
    expired = MagicMock(return_value="expiry_untouched")
    monkeypatch.setattr(supervisor, "run_expired", expired)
    child_calls = []

    def child(spec, stack, payload, fds, mode, **kwargs):
        child_calls.append((spec.occurrence, mode))
        if spec == successor:
            return "idle"
        return negative if len(child_calls) == 1 else "not_admitted"

    monkeypatch.setattr(supervisor, "_run_child", child)
    times = (
        [active.due, active.deadline]
        if admin
        else [control.control.deadline, active.due, active.deadline, successor.due]
    )
    stop = MagicMock(is_set=MagicMock(side_effect=[False] * len(times) + [True]))
    monkeypatch.setattr(supervisor, "_STOP", stop)
    result = supervisor.serve(clock=iter(times).__next__)
    lines = capsys.readouterr().out.splitlines()
    negative_line = f"{active.due.isoformat()} {negative}"
    if admin:
        assert result == supervisor._HALT
        assert lines == [negative_line]
        assert child_calls == [(active.occurrence, "publication-proof")]
        expired.assert_not_called()
        stop.wait.assert_not_called()
    else:
        assert result is None
        expired.assert_called_once_with(control.control)
        assert child_calls == [
            (active.occurrence, "run-once"),
            (successor.occurrence, "run-once"),
        ]
        assert lines == [
            f"{control.control.due.isoformat()} expiry_untouched",
            negative_line,
            f"{successor.due.isoformat()} idle",
        ]
