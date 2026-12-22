"""ModelScope uses disposable PostgreSQL16 and only synthetic wire responses."""

import asyncio
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.services.generation.credential_routes.expansion import (
    Admission,
    CredentialRouteError,
    ExperimentPolicy,
    ProtectedAccount,
)
from app.core.services.generation.credential_routes.modelscope_submit import (
    Dispatch,
    DurableSubmitStore,
    bound_payload,
    resume_persisted,
    submit_once,
)
from f6_tests.test_vk_durable import cluster as _disposable_pg

cluster = _disposable_pg

ACCOUNT = ProtectedAccount("modelscope", "fixture-account", "synthetic-only-bearer")
MODEL = "Tongyi-MAI/Z-Image-Turbo"
PROMPT = "synthetic cat"


async def fixture(disposable):
    url, marker = disposable
    engine = create_async_engine(url, hide_parameters=True)
    async with engine.begin() as conn:
        assert (
            await conn.execute(text("SELECT current_database()"))
        ).scalar_one() == "vk_test"
        assert (
            await conn.execute(
                text(
                    "SELECT shobj_description(oid, 'pg_database') FROM pg_database WHERE datname=current_database()"
                )
            )
        ).scalar_one() == marker
        raw = await conn.get_raw_connection()
        await raw.driver_connection.execute(
            "DROP SCHEMA IF EXISTS modelscope_durable CASCADE"
        )
        await raw.driver_connection.execute(
            Path("deploy/modelscope-durable/schema.sql").read_text()
        )
    return engine


def policy(block=None):
    def evidence(a, r, phase):
        return Admission(
            a.provider,
            a.identity,
            r.model,
            phase,
            "private",
            True,
            phase != block,
            True,
            True,
            datetime.now(UTC).timestamp() + 30,
        )

    return ExperimentPolicy(evidence)


async def seed(engine, capacity=2, count=1, model_capacity=None):
    now = datetime.now(UTC)
    _, value = bound_payload(MODEL, PROMPT)
    result = []
    async with engine.begin() as conn:
        await conn.execute(
            text(
                """
            INSERT INTO modelscope_durable.account_budget VALUES (:account,'window',:start,:end,:cap,0)
        """
            ),
            dict(
                account=ACCOUNT.identity,
                start=now - timedelta(seconds=10),
                end=now + timedelta(minutes=3),
                cap=capacity,
            ),
        )
        await conn.execute(
            text(
                """
            INSERT INTO modelscope_durable.budget VALUES(:account,:model,'window',:start,:end,:cap,0)
        """
            ),
            dict(
                account=ACCOUNT.identity,
                model=MODEL,
                start=now - timedelta(seconds=10),
                end=now + timedelta(minutes=3),
                cap=capacity if model_capacity is None else model_capacity,
            ),
        )
        for _ in range(count):
            d = Dispatch(uuid4(), 0, uuid4(), 1, now + timedelta(minutes=2), "window")
            await conn.execute(
                text(
                    """
                INSERT INTO modelscope_durable.assignment VALUES(
                    :operation,0,:account,:model,'image_generation',:sha,'private',
                    :owner,1,:deadline,'window',true
                )
            """
                ),
                dict(
                    operation=d.operation,
                    account=ACCOUNT.identity,
                    model=MODEL,
                    sha=value,
                    owner=d.owner,
                    deadline=d.deadline,
                ),
            )
            result.append(d)
    return result


async def census(engine):
    async with engine.begin() as conn:
        held = (
            await conn.execute(text("SELECT held FROM modelscope_durable.budget"))
        ).scalar_one()
        shared = (
            await conn.execute(
                text("SELECT held FROM modelscope_durable.account_budget")
            )
        ).scalar_one()
        assert shared == held
        states = (
            (
                await conn.execute(
                    text("SELECT state FROM modelscope_durable.job ORDER BY state")
                )
            )
            .scalars()
            .all()
        )
        return held, states


def wrap(calls, outcome="accepted"):
    async def api(req):
        calls.append(req.method)
        assert req.url.host == "api-inference.modelscope.ai"
        assert req.headers["authorization"] == "Bearer " + ACCOUNT.key
        if req.method == "GET":
            assert req.url.path == "/v1/tasks/task_receipt"
            return httpx.Response(
                200, stream=httpx.ByteStream(b'{"task_status":"RUNNING"}')
            )
        assert req.url.path == "/v1/images/generations"
        assert req.headers["x-modelscope-async-mode"] == "true"
        assert json.loads(req.content) == {"model": MODEL, "prompt": PROMPT}
        if outcome == "timeout":
            raise httpx.ReadTimeout("synthetic response lost")
        if outcome == "redirect":
            return httpx.Response(302, headers={"Location": "https://example.test"})
        return httpx.Response(
            200, stream=httpx.ByteStream(b'{"task_id":"task_receipt"}')
        )

    return lambda: httpx.MockTransport(api)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kind", ["same", "quota", "scope", "unknown", "redirect", "late_policy"]
)
async def test_real_pg_hold_and_no_replay(cluster, kind):
    one = await fixture(cluster)
    two = create_async_engine(cluster[0], hide_parameters=True)
    try:
        d1, d2 = await seed(one, count=2, capacity=1)
        s1, s2 = DurableSubmitStore(one), DurableSubmitStore(two)
        wire = []
        factory = wrap(
            wire, {"unknown": "timeout", "redirect": "redirect"}.get(kind, "accepted")
        )

        async def submit(d, store, prompt=PROMPT):
            return await submit_once(
                prompt,
                MODEL,
                ACCOUNT,
                d,
                store=store,
                policy=policy("wire" if kind == "late_policy" else None),
                transport_factory=factory,
            )

        if kind in {"same", "quota"}:
            values = await asyncio.gather(
                submit(d1, s1), submit(d1 if kind == "same" else d2, s2)
            )
            assert sorted(values) == ["accepted", "not_admitted"]
            assert await census(one) == (1, ["accepted"])
            assert wire == ["POST"]
            _, digest = bound_payload(MODEL, PROMPT)
            accepted = d1 if await s2.known(d1, ACCOUNT.identity, MODEL, digest) else d2
            assert (
                await resume_persisted(
                    accepted,
                    PROMPT,
                    MODEL,
                    ACCOUNT,
                    store=s2,
                    policy=policy(),
                    transport_factory=factory,
                )
                is None
            )
            assert wire == ["POST", "GET"]
            return
        if kind == "scope":
            for altered in (
                replace(d1, epoch=2),
                replace(d1, owner=uuid4()),
                replace(d1, item=1),
                replace(d1, deadline=d1.deadline - timedelta(seconds=1)),
                replace(d1, window_id="other"),
                replace(d1, operation=uuid4()),
            ):
                assert await submit(altered, s1) == "not_admitted"
            assert await submit(d1, s1, "changed prompt") == "not_admitted"
            assert await census(one) == (0, [])
            assert wire == []
            return
        assert await submit(d1, s1) == "reconcile_only"
        assert await submit(d1, s2) == "not_admitted"
        assert await submit(d2, s2) == "not_admitted"  # original hold exhausts budget
        assert await census(one) == (1, ["dispatching"])
        assert wire == ([] if kind == "late_policy" else ["POST"])
        with pytest.raises(CredentialRouteError, match="no_authoritative_task"):
            await resume_persisted(
                d1,
                PROMPT,
                MODEL,
                ACCOUNT,
                store=s2,
                policy=policy(),
                transport_factory=lambda: pytest.fail("unknown receipt polled"),
            )
    finally:
        await one.dispose()
        await two.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["reserve", "handoff", "receipt"])
async def test_commit_ack_loss_preserves_state_without_second_wire(
    cluster,
    monkeypatch,
    phase,
):
    engine = await fixture(cluster)
    try:
        (d,) = await seed(engine)
        worker = DurableSubmitStore(engine)
        wire = []
        original = getattr(worker, phase)

        async def lose_ack(*args):
            await original(*args)
            raise OSError("synthetic dropped DB response after commit")

        monkeypatch.setattr(worker, phase, lose_ack)
        assert (
            await submit_once(
                PROMPT,
                MODEL,
                ACCOUNT,
                d,
                store=worker,
                policy=policy(),
                transport_factory=wrap(wire),
            )
            == "reconcile_only"
        )
        fresh = DurableSubmitStore(engine)
        assert (
            await submit_once(
                PROMPT,
                MODEL,
                ACCOUNT,
                d,
                store=fresh,
                policy=policy(),
                transport_factory=wrap(wire),
            )
            == "not_admitted"
        )
        assert await census(engine) == (
            1,
            [
                {
                    "reserve": "reserved",
                    "handoff": "dispatching",
                    "receipt": "accepted",
                }[phase]
            ],
        )
        assert wire == (["POST"] if phase == "receipt" else [])
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_real_pg_wrong_account_or_overlap_and_no_early_read(cluster):
    engine = await fixture(cluster)
    try:
        (d,) = await seed(engine)
        worker = DurableSubmitStore(engine)
        wire = []
        factory = wrap(wire)
        with pytest.raises(CredentialRouteError, match="generation_not_authorized"):
            await submit_once(
                PROMPT,
                MODEL,
                ACCOUNT,
                d,
                store=worker,
                policy=policy("submit"),
                transport_factory=factory,
            )
        assert (
            await submit_once(
                PROMPT,
                "Qwen/Qwen-Image",
                ACCOUNT,
                d,
                store=worker,
                policy=policy(),
                transport_factory=factory,
            )
            == "not_admitted"
        )
        assert (
            await submit_once(
                PROMPT,
                MODEL,
                replace(ACCOUNT, identity="another"),
                d,
                store=worker,
                policy=policy(),
                transport_factory=factory,
            )
            == "not_admitted"
        )
        with pytest.raises(CredentialRouteError, match="no_authoritative_task"):
            await resume_persisted(
                d,
                PROMPT,
                MODEL,
                ACCOUNT,
                store=worker,
                policy=policy(),
                transport_factory=factory,
            )
        assert await census(engine) == (0, [])
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    """
                INSERT INTO modelscope_durable.account_budget
                SELECT account,'overlap',starts_at,ends_at,capacity,0
                FROM modelscope_durable.account_budget
            """
                )
            )
        assert (
            await submit_once(
                PROMPT,
                MODEL,
                ACCOUNT,
                d,
                store=worker,
                policy=policy(),
                transport_factory=factory,
            )
            == "not_admitted"
        )
        assert not wire
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_real_pg_different_models_race_for_one_shared_account_allowance(cluster):
    one = await fixture(cluster)
    two = create_async_engine(cluster[0], hide_parameters=True)
    try:
        (d1,) = await seed(one, capacity=1)
        second_model = "Qwen/Qwen-Image"
        _, digest = bound_payload(second_model, PROMPT)
        d2 = replace(d1, operation=uuid4(), owner=uuid4())
        async with one.begin() as conn:
            await conn.execute(
                text(
                    """
                INSERT INTO modelscope_durable.budget
                SELECT account,:second_model,window_id,starts_at,ends_at,2,0
                FROM modelscope_durable.budget
            """
                ),
                dict(second_model=second_model),
            )
            await conn.execute(
                text(
                    """
                INSERT INTO modelscope_durable.assignment
                SELECT :operation,item,account,:second_model,action,:digest,audience,
                       :owner,epoch,deadline,window_id,egress_approved
                FROM modelscope_durable.assignment
            """
                ),
                dict(
                    operation=d2.operation,
                    second_model=second_model,
                    digest=digest,
                    owner=d2.owner,
                ),
            )
        sent = []

        def upstream(req):
            requested = json.loads(req.content)["model"]
            assert requested in (MODEL, second_model)
            sent.append(requested)
            return httpx.Response(
                200, stream=httpx.ByteStream(b'{"task_id":"single_cross_model"}')
            )

        answers = await asyncio.gather(
            submit_once(
                PROMPT,
                MODEL,
                ACCOUNT,
                d1,
                store=DurableSubmitStore(one),
                policy=policy(),
                transport_factory=lambda: httpx.MockTransport(upstream),
            ),
            submit_once(
                PROMPT,
                second_model,
                ACCOUNT,
                d2,
                store=DurableSubmitStore(two),
                policy=policy(),
                transport_factory=lambda: httpx.MockTransport(upstream),
            ),
        )
        assert sorted(answers) == ["accepted", "not_admitted"]
        assert len(sent) == 1
        async with one.begin() as conn:
            account_hold = (
                await conn.execute(
                    text("SELECT held FROM modelscope_durable.account_budget")
                )
            ).scalar_one()
            holds = dict(
                (
                    await conn.execute(
                        text("SELECT model,held FROM modelscope_durable.budget")
                    )
                ).all()
            )
            jobs = (
                (await conn.execute(text("SELECT state FROM modelscope_durable.job")))
                .scalars()
                .all()
            )
        assert account_hold == 1
        assert holds == {m: int(m == sent[0]) for m in (MODEL, second_model)}
        assert jobs == ["accepted"]
    finally:
        await one.dispose()
        await two.dispose()


@pytest.mark.asyncio
async def test_real_pg_failed_model_hold_rolls_back_shared_account_hold(cluster):
    engine = await fixture(cluster)
    try:
        first, second = await seed(engine, count=2, capacity=2, model_capacity=1)
        wire = []
        store = DurableSubmitStore(engine)
        for job, expect in ((first, "accepted"), (second, "not_admitted")):
            assert (
                await submit_once(
                    PROMPT,
                    MODEL,
                    ACCOUNT,
                    job,
                    store=store,
                    policy=policy(),
                    transport_factory=wrap(wire),
                )
                == expect
            )
        assert wire == ["POST"]
        assert await census(engine) == (1, ["accepted"])
    finally:
        await engine.dispose()
