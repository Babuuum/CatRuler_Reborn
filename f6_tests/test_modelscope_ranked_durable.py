"""Exact ranked profile with disposable PG, independently decoded fake provider artifacts."""

import asyncio
import hashlib
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from PIL import Image
from sqlalchemy import text

from app.core.services.generation.credential_routes.modelscope_ranked import (
    CDN,
    PROFILE,
    RANKS,
    RankedModelScope,
    RankedReason,
)
from app.core.services.generation.credential_routes.modelscope_submit import (
    Dispatch,
    DurableSubmitStore,
    bound_payload,
    submit_once,
)
from app.core.services.generation.post_generator import PostGenerator
from f6_tests.test_modelscope_durable import ACCOUNT, PROMPT, fixture, policy
from f6_tests.test_modelscope_durable import cluster as source_cluster

cluster = source_cluster


async def ranked(disposable, *, cap=18, operation_count=1):
    engine = await fixture(disposable)
    now = datetime.now(UTC)
    ds = tuple(
        Dispatch(uuid4(), 0, uuid4(), 1, now + timedelta(minutes=2), "window")
        for _ in range(operation_count)
    )
    base = dict(
        account=ACCOUNT.identity,
        start=now - timedelta(seconds=5),
        end=now + timedelta(minutes=3),
        cap=cap,
    )
    async with engine.begin() as conn:
        raw = await conn.get_raw_connection()
        await raw.driver_connection.execute(
            Path("deploy/modelscope-durable/ranked.sql").read_text()
        )
        await conn.execute(
            text(
                """
            INSERT INTO modelscope_durable.account_budget VALUES (:account,'window',:start,:end,:cap,0)
        """
            ),
            base,
        )
        for model in RANKS:
            await conn.execute(
                text(
                    """
                INSERT INTO modelscope_durable.budget VALUES(:account,:model,'window',:start,:end,:cap,0)
            """
                ),
                dict(base, model=model),
            )
        for d in ds:
            v = dict(
                operation=d.operation,
                owner=d.owner,
                deadline=d.deadline,
                account=ACCOUNT.identity,
                prompt_sha=hashlib.sha256(PROMPT.encode()).hexdigest(),
            )
            await conn.execute(
                text(
                    """
                INSERT INTO modelscope_durable.ranked_operation
                VALUES (:operation,:account,:owner,1,:deadline,'window',:prompt_sha)
            """
                ),
                v,
            )
            for item in range(12):
                model = RANKS[item % 3]
                _, digest = bound_payload(model, PROMPT)
                await conn.execute(
                    text(
                        """
                    INSERT INTO modelscope_durable.assignment VALUES(
                        :operation,:item,:account,:model,'image_generation',:sha,'private',
                        :owner,1,:deadline,'window',true
                    )
                """
                    ),
                    dict(v, item=item, model=model, sha=digest),
                )
    return engine, ds


def png(color, *, compress_level=1):
    buffer = BytesIO()
    with Image.new("RGB", (4, 5), (color, 0, 0)) as image:
        image.save(buffer, "PNG", compress_level=compress_level)
    return buffer.getvalue()


def wire(outcomes=(), *, hook=None, task_offset=0):
    """Reuse local outcome/image ordinal independently of synthetic provider IDs."""
    requests, models = [], []

    def reply(payload):
        body = json.dumps(payload).encode()
        return httpx.Response(
            200,
            headers={"content-length": str(len(body))},
            stream=httpx.ByteStream(body),
        )

    async def handler(request):
        requests.append((request.method, request.url.host))
        if hook is not None:
            await hook(request)
        if request.method == "POST":
            assert request.url.host == "api-inference.modelscope.ai"
            assert request.headers["authorization"] == "Bearer " + ACCOUNT.key
            body = json.loads(request.content)
            assert body["prompt"] == PROMPT
            models.append(body["model"])
            number = len(models)
            if number <= len(outcomes) and outcomes[number - 1] == "lost":
                raise httpx.ReadError("synthetic lost receipt", request=request)
            mode = outcomes[number - 1] if number <= len(outcomes) else "good"
            ack = {
                "task_id": f"job_{number + task_offset}",
                "model": body["model"],
                "request_sha": hashlib.sha256(request.content).hexdigest(),
                "ack_code": "fixture_accepted_exact_request",
            }
            status, extra = 200, []
            if mode == "ack_206":
                status = 206
                extra.append(("content-range", "bytes 0-19/120"))
                ack = {
                    "task_id": f"job_{number + task_offset}",
                    "success": False,
                    "error": "ambiguous",
                }
            elif mode == "ack_202":
                status = 202
            elif mode == "ack_conflict":
                ack.update(success=False, error="ambiguous")
            elif mode == "ack_bare":
                ack = {"task_id": f"job_{number + task_offset}"}
            elif mode == "ack_missing":
                del ack["task_id"]
            elif mode == "ack_foreign_model":
                ack["model"] = RANKS[-1]
            elif mode == "ack_foreign_request":
                ack["request_sha"] = "0" * 64
            elif mode == "ack_bad_task":
                ack["task_id"] = "unrelated/task"
            raw = json.dumps(ack).encode()
            length = len(raw)
            if mode == "ack_truncated":
                raw = raw[:24]
            if mode == "ack_framing":
                extra.append(("transfer-encoding", "chunked"))
            if mode == "ack_duplicate_length":
                extra.append(("content-length", str(length)))
            if mode != "ack_missing_length":
                extra.append(("content-length", str(length)))
            extra.append(
                (
                    "content-type",
                    "text/plain" if mode == "ack_wrong_media" else "application/json",
                )
            )
            return httpx.Response(status, headers=extra, stream=httpx.ByteStream(raw))

        task_serial = int(request.url.path.split("_")[-1])
        index = task_serial - task_offset
        mode = outcomes[index - 1] if index <= len(outcomes) else "good"
        if request.url.host == "api-inference.modelscope.ai":
            assert request.headers["authorization"] == "Bearer " + ACCOUNT.key
            identity = {"task_id": f"job_{task_serial}", "model": models[index - 1]}
            if mode == "failed":
                return reply(
                    {
                        **identity,
                        "task_status": "FAILED",
                        "terminal_code": "fixture_job_failed_no_artifact",
                    }
                )
            hostile = {
                "unknown": {**identity, "task_status": "ERROR"},
                "running": {**identity, "task_status": "RUNNING"},
                "bare_failed": {"task_status": "FAILED"},
                "failed_missing_task": {
                    "model": models[index - 1],
                    "task_status": "FAILED",
                    "terminal_code": "fixture_job_failed_no_artifact",
                },
                "failed_wrong_model": {
                    **identity,
                    "model": RANKS[-1],
                    "task_status": "FAILED",
                    "terminal_code": "fixture_job_failed_no_artifact",
                },
                "failed_wrong_task": {
                    **identity,
                    "task_id": "unrelated_task",
                    "task_status": "FAILED",
                    "terminal_code": "fixture_job_failed_no_artifact",
                },
                "failed_no_code": {**identity, "task_status": "FAILED"},
                "failed_conflict": {
                    **identity,
                    "task_status": "FAILED",
                    "success": True,
                    "error": {"code": "ambiguous_gateway"},
                    "terminal_code": "fixture_job_failed_no_artifact",
                },
                "failed_noncanonical": {
                    **identity,
                    "task_status": "Failed",
                    "terminal_code": "fixture_job_failed_no_artifact",
                },
                "failed_output": {
                    **identity,
                    "task_status": "FAILED",
                    "output_images": [],
                    "terminal_code": "fixture_job_failed_no_artifact",
                },
                "success_missing_model": {
                    "task_id": f"job_{task_serial}",
                    "task_status": "SUCCEED",
                    "output_images": [f"https://{CDN}/job_{task_serial}"],
                },
            }
            if mode in hostile:
                return reply(hostile[mode])
            host = "malicious.example" if mode == "hostile" else CDN
            return reply(
                {
                    "task_status": "SUCCEED",
                    "task_id": f"job_{task_serial}",
                    "model": models[index - 1],
                    "output_images": [f"https://{host}/job_{task_serial}"],
                }
            )
        assert request.url.host == CDN
        assert "authorization" not in request.headers
        data = (
            b"not an image"
            if mode == "invalid"
            else png(
                1 if mode == "duplicate" else index,
                compress_level=9 if mode == "duplicate" else 1,
            )
        )
        status = 200
        headers = [("content-type", "image/png")]
        length = len(data)
        if mode == "partial_206":
            status = 206
            data = data[:25]
            length = len(data)
            headers.append(("content-range", f"bytes 0-24/{len(png(index))}"))
        elif mode == "range_200":
            headers.append(("content-range", "bytes 0-24/100"))
        elif mode == "truncated":
            data = data[:25]
        elif mode == "framing_conflict":
            headers.append(("content-length", str(length + 4)))
        elif mode == "chunked":
            headers.append(("transfer-encoding", "chunked"))
        elif mode == "overlong":
            length -= 1
        if mode != "missing_length":
            headers.append(("content-length", str(length)))
        return httpx.Response(status, headers=headers, stream=httpx.ByteStream(data))

    return requests, models, lambda: httpx.MockTransport(handler)


def provider(engine, factory, *, check=None, **kw):
    return RankedModelScope(
        DurableSubmitStore(engine),
        ACCOUNT,
        check or policy(),
        enabled=kw.pop("enabled", True),
        transport_factory=factory,
        fixture_terminal_contract=kw.pop("fixture_terminal_contract", True),
        fixture_ack_contract=kw.pop("fixture_ack_contract", True),
        **kw,
    )


async def counters(engine):
    async with engine.begin() as conn:
        return (
            await conn.execute(
                text(
                    """
            SELECT (SELECT sum(held) FROM modelscope_durable.account_budget),
                   (SELECT sum(held) FROM modelscope_durable.budget),
                   (SELECT count(*) FROM modelscope_durable.job),
                   (SELECT count(*) FROM modelscope_durable.ranked_step WHERE state='winner')
        """
                )
            )
        ).one()


@pytest.mark.asyncio
async def test_exact_generator_four_and_restart(cluster):
    engine, (d,) = await ranked(cluster)
    try:
        requests, models, factory = wire()
        actual = PostGenerator(
            SimpleNamespace(
                OPEN_ROUTER_API_KEY="",
                HUGGING_FACE_API_KEY="",
                POLLEN_API_KEY="",
            )
        )
        assert all(
            config.provider != "modelscope"
            for _, _, config in actual.registered_models()
        )
        result = await actual.generate_ranked_images(
            PROMPT, dispatch=d, provider=provider(engine, factory)
        )
        assert result.ready and len({im.pixel_sha for im in result.images}) == 4
        assert models == [RANKS[0]] * 4
        assert await counters(engine) == (4, 4, 4, 4)
        assert [r.reason for r in result.reports] == [RankedReason.WINNER] * 4
        count = len(requests)
        assert (
            await actual.generate_ranked_images(
                PROMPT, dispatch=d, provider=provider(engine, factory)
            )
        ).images == result.images
        assert len(requests) == count
    finally:
        await engine.dispose()


@pytest.mark.parametrize("outcomes", [("failed",), ("invalid",), ("good", "duplicate")])
@pytest.mark.asyncio
async def test_terminal_successor_and_no_hold_refund(cluster, outcomes):
    engine, (d,) = await ranked(cluster)
    try:
        _, models, factory = wire(outcomes)
        result = await provider(engine, factory).generate(PROMPT, d)
        assert result.ready
        assert models.count(RANKS[1]) == 1
        assert await counters(engine) == (5, 5, 5, 4)
        assert len({im.pixel_sha for im in result.images}) == 4
    finally:
        await engine.dispose()


@pytest.mark.parametrize("outcome", ["lost", "unknown", "hostile"])
@pytest.mark.asyncio
async def test_unknown_stops_no_resubmit(cluster, outcome):
    engine, (d,) = await ranked(cluster)
    try:
        requests, models, factory = wire((outcome,))
        assert not (await provider(engine, factory).generate(PROMPT, d)).ready
        assert not (await provider(engine, factory).generate(PROMPT, d)).ready
        assert models == [RANKS[0]]
        assert await counters(engine) == (1, 1, 1, 0)
        assert all(host != CDN for _, host in requests)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_denied_and_legacy_path_cannot_claim_ranked_slots(cluster):
    engine, (d,) = await ranked(cluster)
    try:
        requests, _, factory = wire()
        with pytest.raises(RuntimeError, match="generation_not_authorized"):
            await provider(engine, factory, enabled=False).generate(PROMPT, d)
        with pytest.raises(RuntimeError, match="generation_not_authorized"):
            await provider(engine, factory).generate(
                PROMPT, d, profile=PROFILE + "-forged"
            )
        assert not (
            await provider(engine, factory).generate(PROMPT + " changed", d)
        ).ready
        assert not (
            await provider(engine, factory).generate(PROMPT, replace(d, epoch=2))
        ).ready
        assert (
            await submit_once(
                PROMPT,
                RANKS[0],
                ACCOUNT,
                d,
                store=DurableSubmitStore(engine),
                policy=policy(),
                transport_factory=factory,
            )
            == "not_admitted"
        )
        assert not requests
        assert await counters(engine) == (0, 0, 0, 0)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_two_workers_account_budget_shared_across_successors(cluster):
    engine, ds = await ranked(cluster, cap=1, operation_count=2)
    try:
        requests, models, factory = wire(("failed",))
        results = await asyncio.gather(
            *(provider(engine, factory).generate(PROMPT, d) for d in ds)
        )
        assert not any(result.ready for result in results)
        assert models == [RANKS[0]]
        assert ("GET", CDN) not in requests
        assert await counters(engine) == (1, 1, 1, 0)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_authority_revoked_after_poll_prevents_download_and_successor(cluster):
    engine, (d,) = await ranked(cluster)
    try:
        permitted = policy()
        from app.core.services.generation.credential_routes.expansion import (
            ExperimentPolicy,
        )

        revoked = False

        def check(a, r, phase):
            if revoked:
                return None
            return permitted.evaluate(a, r, phase)

        async def hook(request):
            nonlocal revoked
            if request.method == "GET":
                revoked = True

        requests, models, factory = wire(hook=hook)
        result = await provider(
            engine, factory, check=ExperimentPolicy(check)
        ).generate(PROMPT, d)
        assert not result.ready
        assert result.reports[-1].reason == RankedReason.AUTHORITY_DENIED
        assert models == [RANKS[0]]
        assert ("GET", CDN) not in requests
    finally:
        await engine.dispose()


@pytest.mark.parametrize("phase", ["reserve", "handoff"])
@pytest.mark.asyncio
async def test_ranked_known_commit_then_lost_ack_never_wires(
    cluster, monkeypatch, phase
):
    engine, (d,) = await ranked(cluster)
    try:
        calls, _, factory = wire()
        runtime = provider(engine, factory)
        original = getattr(runtime._store, phase)

        async def unknown(*args, **kwargs):
            result = await original(*args, **kwargs)
            assert result
            raise OSError("synthetic ACK vanished after known database commit")

        monkeypatch.setattr(runtime._store, phase, unknown)
        assert not (await runtime.generate(PROMPT, d)).ready
        assert not (await provider(engine, factory).generate(PROMPT, d)).ready
        assert calls == []
        assert await counters(engine) == (1, 1, 1, 0)
        async with engine.begin() as conn:
            state = (
                await conn.execute(text("SELECT state FROM modelscope_durable.job"))
            ).scalar_one()
        assert state == ("reserved" if phase == "reserve" else "dispatching")
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_additive_schema_leaves_historical_hold_immutable_and_default_denied(
    cluster,
):
    engine = await fixture(cluster)
    try:
        from f6_tests.test_modelscope_durable import census, seed, wrap

        (original,) = await seed(engine)
        calls = []
        assert (
            await submit_once(
                PROMPT,
                RANKS[-1],
                ACCOUNT,
                original,
                store=DurableSubmitStore(engine),
                policy=policy(),
                transport_factory=wrap(calls),
            )
            == "accepted"
        )
        before = await census(engine)
        async with engine.connect() as conn:
            raw = await conn.get_raw_connection()
            await raw.driver_connection.execute(
                Path("deploy/modelscope-durable/ranked.sql").read_text()
            )
        assert await census(engine) == before == (1, ["accepted"])
        async with engine.begin() as conn:
            granted = (
                await conn.execute(
                    text(
                        """
                SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace,
                    LATERAL aclexplode(coalesce(c.relacl,acldefault('r', c.relowner))) a
                WHERE n.nspname='modelscope_durable' AND c.relname IN ('ranked_operation','ranked_step')
                    AND a.grantee=0
            """
                    )
                )
            ).first()
        assert granted is None
        assert calls == ["POST"]
    finally:
        await engine.dispose()


@pytest.mark.parametrize(
    "outcome",
    [
        "bare_failed",
        "failed_missing_task",
        "failed_wrong_model",
        "failed_wrong_task",
        "failed_no_code",
        "failed_conflict",
        "failed_noncanonical",
        "failed_output",
        "success_missing_model",
        "partial_206",
        "range_200",
        "truncated",
        "framing_conflict",
        "chunked",
        "overlong",
        "missing_length",
    ],
)
@pytest.mark.asyncio
async def test_uncertain_contract_keeps_exact_accepted_task_without_successor(
    cluster, outcome
):
    engine, (d,) = await ranked(cluster)
    try:
        _, models, factory = wire((outcome,))
        for _ in range(2):
            result = await provider(engine, factory).generate(PROMPT, d)
            assert not result.ready
            assert result.reports[-1].reason == RankedReason.UNCERTAIN
        assert models == [RANKS[0]]
        assert await counters(engine) == (1, 1, 1, 0)
        async with engine.begin() as conn:
            receipt = (
                await conn.execute(
                    text("SELECT state,task_id FROM modelscope_durable.job")
                )
            ).one()
            rank = (
                await conn.execute(
                    text("SELECT state FROM modelscope_durable.ranked_step")
                )
            ).scalar_one()
        assert receipt == ("accepted", "job_1")
        assert rank == "started"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_terminal_fixture_code_never_enabled_in_default_policy(cluster):
    engine, (d,) = await ranked(cluster)
    try:
        _, models, factory = wire(("failed",))
        result = await provider(
            engine, factory, fixture_terminal_contract=False
        ).generate(PROMPT, d)
        assert not result.ready and result.reports[-1].reason == RankedReason.UNCERTAIN
        assert models == [RANKS[0]]
        assert await counters(engine) == (1, 1, 1, 0)
    finally:
        await engine.dispose()


@pytest.mark.parametrize(
    "outcome",
    [
        "ack_206",
        "ack_202",
        "ack_conflict",
        "ack_bare",
        "ack_missing",
        "ack_foreign_model",
        "ack_foreign_request",
        "ack_bad_task",
        "ack_truncated",
        "ack_framing",
        "ack_duplicate_length",
        "ack_missing_length",
        "ack_wrong_media",
    ],
)
@pytest.mark.asyncio
async def test_uncertain_ack_never_records_task_polls_or_submits_successor(
    cluster, outcome
):
    engine, (d,) = await ranked(cluster)
    try:
        calls, models, factory = wire((outcome,))
        for _ in range(2):
            result = await provider(engine, factory).generate(PROMPT, d)
            assert not result.ready
            assert result.reports[-1].reason == RankedReason.UNCERTAIN
        assert models == [RANKS[0]]
        assert calls == [("POST", "api-inference.modelscope.ai")]
        assert await counters(engine) == (1, 1, 1, 0)
        async with engine.begin() as conn:
            receipt = (
                await conn.execute(
                    text("SELECT state,task_id FROM modelscope_durable.job")
                )
            ).one()
            rank = (
                await conn.execute(
                    text("SELECT state FROM modelscope_durable.ranked_step")
                )
            ).scalar_one()
        assert receipt == ("dispatching", None)
        assert rank == "started"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_enabled_ranked_without_fixture_ack_contract_never_arms(cluster):
    engine, (d,) = await ranked(cluster)
    try:
        calls, _, factory = wire()
        runtime = provider(engine, factory, fixture_ack_contract=False)
        with pytest.raises(RuntimeError, match="generation_not_authorized"):
            await runtime.generate(PROMPT, d)
        assert not calls
        assert await counters(engine) == (0, 0, 0, 0)
    finally:
        await engine.dispose()
