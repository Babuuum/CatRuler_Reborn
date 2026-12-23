import asyncio
import json
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.publication_queue.runtime import RuntimeDeniedError
from tools import catruler_queue_retire_admin02 as retire


def receipt(*, due=None, plan=None):
    if due is None:
        due = datetime(2031, 1, 3, 10, tzinfo=UTC)
    spec = (
        SimpleNamespace(
            source=retire.AFFECTED,
            image=retire.OCI,
            target="synthetic",
            occurrence=uuid4(),
            due=due,
            prepare_at=due - timedelta(minutes=10),
            deadline=due + timedelta(minutes=1),
            plan_hash=lambda: "a" * 64,
        )
        if plan is None
        else plan
    )
    dates = (
        spec.prepare_at - timedelta(seconds=2),
        spec.prepare_at - timedelta(seconds=1),
        spec.prepare_at + timedelta(seconds=1),
        spec.prepare_at + timedelta(seconds=2),
        spec.prepare_at + timedelta(seconds=3),
        spec.prepare_at + timedelta(seconds=4),
        spec.prepare_at + timedelta(minutes=2),
        spec.due,
        spec.deadline,
        spec.deadline + timedelta(seconds=1),
        spec.deadline + timedelta(seconds=2),
        max(datetime.now(UTC), spec.deadline) + timedelta(seconds=3),
        max(datetime.now(UTC), spec.deadline) + timedelta(seconds=4),
    )
    data = retire.FIXED | {
        key: sha256(key.encode()).hexdigest() for key in retire.HASHES
    }
    data |= {
        n: t.isoformat().replace("+00:00", "Z")
        for n, t in zip(retire.TIMES, dates, strict=True)
    }
    data |= dict(
        target=spec.target,
        plan=spec.plan_hash(),
        occurrence=str(spec.occurrence),
        approval=str(uuid4()),
        owner=str(uuid4()),
    )
    return data, spec, dates[-1]


def test_exact_canonical_hash_and_readback_identity():
    data, spec, now = receipt()
    params = retire.attest(json.dumps(data).encode(), spec, now)
    assert params == retire.attest(
        json.dumps(data, sort_keys=True, indent=2).encode(), spec, now
    )
    changed = retire.attest(
        json.dumps(data | {"fresh_quiescence_hash": "b" * 64}).encode(), spec, now
    )
    assert changed["attestation"] != params["attestation"]
    assert params["due"] == spec.due and params["occurrence"] == spec.occurrence


@pytest.mark.parametrize(
    "field,value",
    [
        ("source", "0" * 40),
        ("installed_oci", "sha256:" + "0" * 64),
        ("supervisor_sha", "0" * 64),
        ("causal_scope", "network_absent"),
        ("provenance", "another_site"),
        ("historical_cgroup_census", "available"),
        ("historical_child_start", "none"),
        ("historical_billing_get", "none"),
        ("runtime_sha", "0" * 64),
        ("resolver_sha", "0" * 64),
        ("prep_worker_sha", "0" * 64),
        ("admin_proof_sql_sha", "0" * 64),
        ("marker_sha", ""),
        ("phase_order_proof_hash", None),
        ("immutable_event_receipt_hash", []),
        ("historical_syscall_census", "available"),
        ("entrypoint_census_hash", None),
        ("boot_binding_hash", "unset"),
        ("invocation_binding_hash", []),
        ("unit_execstart_cgroup_hash", ""),
        ("plan", "b" * 64),
        ("target", "other"),
        ("occurrence", "a" * 32),
        ("issue", "2031-01-03T10:01:04"),
        ("version", True),
        ("manager_stop", "2031-01-03T10:00:00Z"),
        ("marker", "2031-01-03T09:49:00Z"),
        ("audit", "2031-01-03T10:00:59Z"),
        ("not_admitted", "2031-01-03T09:50:01Z"),
    ],
)
def test_closed_attestation_fields(field, value):
    data, spec, now = receipt()
    with pytest.raises(RuntimeDeniedError):
        retire.attest(json.dumps(data | {field: value}).encode(), spec, now)


@pytest.mark.parametrize(
    "kind", ["stale", "future", "duplicate", "omitted", "extra", "duplicated_hash"]
)
def test_attestation_evidence_binding_and_time(kind):
    data, spec, now = receipt()
    raw = json.dumps(data)
    if kind == "stale":
        now += timedelta(minutes=6)
    if kind == "future":
        now -= timedelta(seconds=1)
    if kind == "duplicate":
        raw = raw[:-1] + ', "version":1}'
    if kind == "omitted":
        del data["fresh_quiescence_hash"]
        raw = json.dumps(data)
    if kind == "extra":
        raw = json.dumps(data | {"host_no_wire": True})
    if kind == "duplicated_hash":
        raw = json.dumps(data | {"marker_receipt_hash": data["claim_receipt_hash"]})
    with pytest.raises(ValueError if kind == "duplicate" else RuntimeDeniedError):
        retire.attest(raw.encode(), spec, now)


@pytest.mark.parametrize("confirm", [True, False])
def test_commit_ack_uncertain_reads_exact_once_never_reissues(monkeypatch, confirm):
    from contextlib import asynccontextmanager

    data, spec, now = receipt()
    spec.database = "fixture"
    p = retire.attest(json.dumps(data).encode(), spec, now)
    plan = SimpleNamespace(control=spec, run=())
    plan.validate = lambda: plan
    writes = []
    queries = []

    class Result:
        def scalar_one(self):
            return True

    class Engine:
        @asynccontextmanager
        async def begin(self):
            yield self
            raise OSError("synthetic acknowledgement loss")

        async def execute(self, stmt, params):
            assert stmt is retire._ARCHIVE and params is p
            writes.append(params)
            return Result()

    async def admit(_, received, __, *, locked):
        assert received is spec and locked

    async def history(_, target):
        assert target == spec.target
        return [
            (
                spec.due,
                spec.plan_hash(),
                True,
                spec.prepare_at,
                spec.deadline,
                None,
                "missed",
            )
        ], []

    async def readback(_, __, received, params):
        assert received is spec and params is p
        queries.append(params)
        return confirm

    monkeypatch.setattr(retire, "_admission", admit)
    monkeypatch.setattr(retire, "_history", history)
    monkeypatch.setattr(retire, "_readback", readback)

    async def verify():
        if confirm:
            assert (
                await retire.archive(Engine(), {"database": spec.database}, plan, p)
                == "retired"
            )
        else:
            with pytest.raises(retire.ArchiveUnknownError):
                await retire.archive(Engine(), {"database": spec.database}, plan, p)

    asyncio.run(verify())
    assert writes == [p] and queries == [p]
