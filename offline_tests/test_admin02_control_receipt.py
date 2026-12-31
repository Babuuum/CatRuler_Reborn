"""Actual protected filesystem cases in the isolated private child namespace."""

import os
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from app.publication_queue.admin_prep import AdminEnvelope
from app.publication_queue.runtime import RuntimeDeniedError
from f6_tests.test_queue_supervisor import plans
from offline_tests.test_prep_handoff_subprocess import subprocess_boundary  # noqa:F401
from tools import catruler_queue_supervisor as supervisor


def setup():
    spec = plans(datetime(2030, 1, 2, 12, tzinfo=UTC))[0].control
    env = AdminEnvelope(
        uuid4(), spec.plan_hash(), "f" * 64, spec.due + timedelta(seconds=30)
    )
    return spec, env


def name(spec, stage):
    return supervisor.BILLING_STATE / f"admin-control-{spec.plan_hash()}-{stage}.json"


def test_immutable_receipt_and_exclusive_lock(subprocess_boundary):  # noqa:F811
    spec, env = setup()
    with supervisor._effect_fence() as fence:
        assert not supervisor._control_receipt(spec, env, fence, "intent")
        assert supervisor._control_receipt(spec, env, fence, "intent", create=True)
        path = name(spec, "intent")
        expected = path.read_bytes()
        assert supervisor._control_receipt(spec, env, fence, "intent")
        assert not supervisor._control_receipt(spec, env, fence, "intent", create=True)
        assert path.read_bytes() == expected
        with pytest.raises(BlockingIOError):
            with supervisor._effect_fence():
                pytest.fail("second effect lock admitted")
    with supervisor._effect_fence() as fresh:
        assert supervisor._control_receipt(spec, env, fresh, "intent")
        assert not supervisor._control_receipt(spec, env, fresh, "prepared")


@pytest.mark.parametrize(
    "fault",
    ["corrupt", "wrong_mode", "symlink", "hardlink", "wrong_approval", "wrong_expiry"],
)
def test_receipt_untrusted_never_created_or_accepted(
    subprocess_boundary, fault  # noqa:F811
):  # noqa:F811
    spec, env = setup()
    path = name(spec, "intent")
    with supervisor._effect_fence() as fence:
        if fault in ("wrong_mode", "wrong_approval", "wrong_expiry"):
            assert supervisor._control_receipt(spec, env, fence, "intent", create=True)
            if fault == "wrong_mode":
                path.chmod(0o644)
            elif fault == "wrong_approval":
                env = AdminEnvelope(uuid4(), env.plan, env.configuration, env.expires)
            else:
                env = AdminEnvelope(
                    env.approval,
                    env.plan,
                    env.configuration,
                    env.expires + timedelta(seconds=1),
                )
        elif fault == "corrupt":
            path.write_bytes(b"malformed")
            path.chmod(0o600)
        else:
            sentinel = path.with_name("sentinel")
            sentinel.write_bytes(b"synthetic-only")
            sentinel.chmod(0o600)
            if fault == "symlink":
                path.symlink_to(sentinel)
            else:
                path.hardlink_to(sentinel)
        for create in (False, True):
            with pytest.raises((RuntimeDeniedError, OSError, ValueError)):
                supervisor._control_receipt(spec, env, fence, "intent", create=create)
        if fault in ("symlink", "hardlink"):
            assert sentinel.read_bytes() == b"synthetic-only"


@pytest.mark.parametrize("fault", ["short_write", "file_fsync", "directory_fsync"])
def test_failed_receipt_creation_never_reissues_intent(
    subprocess_boundary, monkeypatch, fault  # noqa:F811
):  # noqa:F811
    spec, env = setup()
    with supervisor._effect_fence() as fence:
        write, fsync = os.write, os.fsync

        def short(fd, raw):
            return write(fd, raw[:1])

        def bad_fsync(fd):
            if (fd == fence.directory) == (fault == "directory_fsync"):
                raise OSError("synthetic persist failure")
            return fsync(fd)

        with monkeypatch.context() as m:
            if fault == "short_write":
                m.setattr(supervisor.os, "write", short)
            else:
                m.setattr(supervisor.os, "fsync", bad_fsync)
            with pytest.raises((OSError, RuntimeDeniedError)):
                supervisor._control_receipt(spec, env, fence, "intent", create=True)
    with supervisor._effect_fence() as fresh:
        if fault == "short_write":
            with pytest.raises((RuntimeDeniedError, ValueError)):
                supervisor._control_receipt(spec, env, fresh, "intent", create=True)
        else:
            assert supervisor._control_receipt(spec, env, fresh, "intent")
            assert not supervisor._control_receipt(
                spec, env, fresh, "intent", create=True
            )
        assert not supervisor._control_receipt(spec, env, fresh, "prepared")


@pytest.mark.parametrize(
    "negative",
    [
        "expiry_not_admitted",
        "expiry_deferred",
        "expiry_unresolved",
        "not_admitted",
        "child_unresolved",
    ],
)
def test_failed_admin_control_stops_after_one_db_only_expiry_even_if_negative(
    subprocess_boundary, monkeypatch, negative, capsys  # noqa:F811
):  # noqa:F811
    import json
    from types import SimpleNamespace

    from app.publication_queue.admin_prep import role_configuration_digest

    spec, _ = setup()
    record = {"synthetic": True}
    env = AdminEnvelope(
        uuid4(),
        spec.plan_hash(),
        role_configuration_digest(record),
        spec.due + timedelta(seconds=30),
    )
    config = supervisor.STATE / "config"
    config.mkdir(mode=0o700)
    for name, value in (
        ("plan.json", {"control": spec.protected_fields(), "run": []}),
        ("roles.json", record),
        ("admin-prep.json", env.payload()),
    ):
        path = config / name
        path.write_text(json.dumps(value, default=str))
        path.chmod(0o600)
    monkeypatch.setattr(supervisor, "CONFIG", config)
    calls = []

    def tick(actual, *, fence):
        assert actual == spec
        supervisor._check_effect_fence(fence)
        calls.append("one_effect_tick")
        return "admin_prep_blocked"

    def expiry(actual):
        assert actual == spec
        calls.append("one_read_only_expiry")
        return negative

    monkeypatch.setattr(supervisor, "run_tick", tick)
    monkeypatch.setattr(supervisor, "run_expired", expiry)
    monkeypatch.setattr(
        supervisor, "_STOP", SimpleNamespace(is_set=lambda: False, wait=lambda _: None)
    )
    ticks = iter(
        [
            spec.prepare_at + timedelta(seconds=1),
            spec.prepare_at + timedelta(seconds=2),
            spec.deadline + timedelta(seconds=1),
        ]
    )
    assert supervisor.serve(clock=lambda: next(ticks)) == supervisor._HALT
    assert calls == ["one_effect_tick", "one_read_only_expiry"]
    assert negative in capsys.readouterr().out
