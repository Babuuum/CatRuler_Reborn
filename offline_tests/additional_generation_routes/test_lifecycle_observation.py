"""Provider-lifecycle pure fences and existing child protocol behavior."""

import json
import subprocess
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.core.services.generation.observation import Channel, StorageScope
from app.publication_queue.lifecycle_observation import LifecycleObservation, for_spec
from app.publication_queue.runtime import RoleBindings, Runtime, RuntimeSpec
from tools.catruler_queue_supervisor import child_status


def context(spec=None, *, capacity=256):
    due = datetime.now(UTC) + timedelta(minutes=12)
    spec = spec or RuntimeSpec(
        "a" * 40,
        "sha256:" + "b" * 64,
        "fixture",
        "publication_f6",
        "vk_test",
        "vk_owner",
        1,
        "synthetic-queue-name",
        uuid4(),
        uuid4(),
        11,
        "42",
        "1" * 32,
        uuid4(),
        due,
        due + timedelta(minutes=1),
        1,
        "photo",
        "wall",
        "reader",
        "provider",
        True,
    )
    channel = Channel(
        spec.source,
        installed_oci=spec.image,
        capacity=capacity,
        storage_scope=StorageScope(uuid4(), spec.epoch),
    )
    return spec, LifecycleObservation(channel, spec.target, spec.due, spec.occurrence)


def rows(trace):
    data, dropped = trace.channel.drain()
    assert all("synthetic-queue-name" not in line for line in data)
    return [json.loads(line) for line in data], dropped


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "extra", ["absent", "matched", "wrong-release", "other-occurrence"]
)
async def test_window_denial_no_added_provider_or_db_for_any_observation(
    extra, monkeypatch
):
    spec, trace = context()
    observed = None if extra == "absent" else trace
    if extra == "wrong-release":
        spec = replace(spec, source="c" * 40)
    if extra == "other-occurrence":
        spec = replace(spec, occurrence=uuid4())

    def unavailable(*args, **kwargs):
        pytest.fail("before-window cannot use domain or provider credentials/IO")

    runtime = Runtime(
        spec,
        None,
        unavailable,
        RoleBindings(*([unavailable] * 4)),
        _observation=observed,
    )
    monkeypatch.setattr(runtime, "_preflight", unavailable)
    assert await runtime.once() == "standby"
    records, drops = rows(trace)
    assert not drops
    if extra == "matched":
        assert [(r["stage"], r["signal"], r["reason"], r["mode"]) for r in records] == [
            ("window", "denied", "before_window", None),
        ]
    else:
        assert records == []


@pytest.mark.parametrize("case", ["ready", "spoofed-output", "timeout"])
def test_child_stdout_status_is_not_authoritative_receipt(case, capsys):
    spec, trace = context()
    obs = for_spec(trace, spec)
    calls = []

    def communicate(timeout):
        calls.append(("communicate", timeout))
        if case == "timeout":
            raise subprocess.TimeoutExpired("synthetic", timeout)
        return ("ready\n" if case == "ready" else "unexpected synthetic stdout", "")

    proc = SimpleNamespace(
        communicate=communicate,
        terminate=lambda: calls.append(("terminate",)),
        wait=lambda timeout: calls.append(("wait", timeout)),
    )
    assert (
        child_status(proc, budget=1, _observation=obs)
        == {
            "ready": "ready",
            "spoofed-output": "not_admitted",
            "timeout": "interrupted",
        }[case]
    )
    assert capsys.readouterr() == ("", "")
    records, drops = rows(trace)
    assert not drops and len(records) == 1
    assert (records[0]["stage"], records[0]["signal"], records[0]["reason"]) == {
        "ready": ("child", "parsed", None),
        "spoofed-output": ("child", "unknown", "invalid"),
        "timeout": ("child", "unknown", "deadline"),
    }[case]
    assert calls == (
        [("communicate", 1)]
        if case != "timeout"
        else [
            ("communicate", 1),
            ("terminate",),
            ("wait", 3),
        ]
    )


@pytest.mark.parametrize(
    "old_epoch, expected",
    [
        (None, ("unknown", "unresolved")),
        (1, ("unknown", "stale")),
        (2, ("durable_commit_ack", "missed")),
    ],
)
def test_sweep_provenance_matches_only_the_actual_returned_epoch(old_epoch, expected):
    from app.publication_queue.lifecycle_observation import record_sweep

    spec, _ = context()
    spec = replace(spec, epoch=2)
    _, trace = context(spec)
    obs = for_spec(trace, spec)
    record_sweep(obs, (spec.target, spec.due), iter(()))
    record_sweep(
        obs,
        (spec.target, spec.due),
        iter([SimpleNamespace(state="missed", epoch=old_epoch)]),
    )
    records, drops = rows(trace)
    assert not drops and [(r["signal"], r["reason"]) for r in records] == [
        ("denied", "not_claimed"),
        expected,
    ]
