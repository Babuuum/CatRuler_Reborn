"""Provider branch causal trace checked against PG and physical fake requests."""

import hashlib
import json
from io import BytesIO
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest
from PIL import Image
from sqlalchemy import event, text

from app.core.services.generation.credential_routes.modelscope_ranked import CDN
from app.core.services.generation.observation import Channel, Observer, Route, Scope
from app.core.services.generation.post_generator import PostGenerator
from f6_tests.test_modelscope_ranked_durable import (
    PROMPT,
    counters,
    provider,
    ranked,
    wire,
)
from f6_tests.test_modelscope_ranked_durable import cluster as source_cluster

cluster = source_cluster
_RELEASE = "72ca119b2bca1ee99203624e5ef67bb994c3103b"
_EXPECTED = ("Qwen/Qwen-Image", "Qwen/Qwen-Image-2.1-Turbo", "Tongyi-MAI/Z-Image-Turbo")
_API = "api-inference.modelscope.ai"


def generator():
    return PostGenerator(
        SimpleNamespace(
            OPEN_ROUTER_API_KEY="",
            HUGGING_FACE_API_KEY="",
            POLLEN_API_KEY="",
        )
    )


def create_observer(d, capacity=256):
    return Observer(
        Channel(_RELEASE, capacity=capacity),
        Scope(d.operation, d.epoch, uuid4(), uuid4()),
        Route.MODELSCOPE_RANKED,
    )


@pytest.mark.parametrize("frame", range(4))
@pytest.mark.parametrize("rank", range(3))
@pytest.mark.parametrize("mode", ["good", "ack_206", "partial_206"])
@pytest.mark.asyncio
async def test_ranked_trace_frame_rank_matches_physical_request_and_db(
    cluster, frame, rank, mode
):
    engine, (d,) = await ranked(cluster)
    try:
        outcomes = ("good",) * frame + ("failed",) * rank + (mode,)
        calls, models, factory = wire(outcomes)
        obs = create_observer(d)
        result = await generator().generate_ranked_images(
            PROMPT, dispatch=d, provider=provider(engine, factory), _obs=obs
        )
        records, drops = obs.channel.drain()
        rows = [json.loads(v) for v in records]
        selected = [r for r in rows if (r["frame"], r["rank"]) == (frame, rank)]
        all_actual = [r for r in rows if r["signal"] == "handler_entered"]
        assert drops == 0
        assert [r["method"] for r in all_actual] == [method for method, _ in calls]
        assert all(r["mode"] == "synthetic_fixture" for r in all_actual)
        assert all(
            PROMPT not in row and "job_" not in row and CDN not in row
            for row in records
        )
        assert all(
            r["model"] == _EXPECTED[rank]
            and r["operation"] == d.operation.hex
            and r["attempt"] == obs.scope.attempt.hex
            for r in selected
        )
        handler_stages = [
            r["stage"] for r in selected if r["signal"] == "handler_entered"
        ]
        stages = [(r["stage"], r["signal"]) for r in selected]
        assert stages[:4] == [
            ("admission", "started"),
            ("reserve", "durable_commit_ack"),
            ("handoff", "durable_commit_ack"),
            ("submit", "handler_entered"),
        ]
        if mode == "good":
            assert handler_stages == ["submit", "poll", "download"]
            assert ("format", "proof_checked") in stages
            assert ("winner", "durable_commit_ack") in stages
            assert result.ready and await counters(engine) == (4 + rank,) * 3 + (4,)
        elif mode == "ack_206":
            assert handler_stages == ["submit"]
            assert stages[-1] == ("submit", "unknown")
            assert ("receipt", "durable_commit_ack") not in stages
            assert not result.ready and calls[-1] == ("POST", _API)
            assert len(models) == frame + rank + 1
        else:
            assert handler_stages == ["submit", "poll", "download"]
            assert stages[-1] == ("download", "unknown")
            assert ("download", "body_complete") not in stages
            assert not result.ready and calls[-1] == ("GET", CDN)
            assert len(models) == frame + rank + 1
    finally:
        await engine.dispose()


async def operation_evidence(engine, d):
    async with engine.begin() as conn:
        return tuple(
            (
                item,
                state,
                task,
                frame,
                rank,
                phase,
                pixel,
                hashlib.sha256(artifact).hexdigest() if artifact is not None else None,
            )
            for item, state, task, frame, rank, phase, pixel, artifact in (
                await conn.execute(
                    text(
                        """
                    SELECT j.item,j.state,j.task_id,s.frame,s.rank,s.state,s.pixel_sha,s.artifact
                    FROM modelscope_durable.job j
                    LEFT JOIN modelscope_durable.ranked_step s USING (operation, item)
                    WHERE j.operation=:op ORDER BY j.item
                """
                    ),
                    {"op": d.operation},
                )
            ).all()
        )


def ready_evidence(result, rows, offset):
    assert result.ready and len(rows) == 4
    expected_task_ids = tuple(f"job_{i}" for i in range(1 + offset, 5 + offset))
    assert tuple(row[2] for row in rows) == expected_task_ids
    fingerprints = []
    for frame, (row, image) in enumerate(zip(rows, result.images, strict=True)):
        with Image.open(BytesIO(image.data)) as decoded:
            decoded.load()
            assert decoded.getpixel((0, 0)) == (frame + 1, 0, 0)
        byte_sha = hashlib.sha256(image.data).hexdigest()
        assert row[:2] == (frame * 3, "accepted")
        assert row[3:6] == (frame, 0, "winner")
        assert row[6:] == (image.pixel_sha, byte_sha)
        fingerprints.append((image.pixel_sha, byte_sha))
    assert len({pixel for pixel, _ in fingerprints}) == 4
    return tuple(fingerprints)


@pytest.mark.parametrize("saturated_first", [False, True])
@pytest.mark.asyncio
async def test_missing_and_saturated_observation_never_changes_domain_acceptance(
    cluster,
    saturated_first,
):
    engine, ds = await ranked(cluster, operation_count=2)
    try:
        assert ds[0].operation != ds[1].operation
        first = fingerprints = None
        for i, d in enumerate(ds):
            offset = i * 4
            calls, models, factory = wire(task_offset=offset)
            obs = (
                create_observer(d, capacity=1) if (i == 0) == saturated_first else None
            )
            result = await generator().generate_ranked_images(
                PROMPT, dispatch=d, provider=provider(engine, factory), _obs=obs
            )
            assert result.ready
            assert calls == [("POST", _API), ("GET", _API), ("GET", CDN)] * 4
            assert models == [_EXPECTED[0]] * 4
            rows = await operation_evidence(engine, d)
            actual = ready_evidence(result, rows, offset)
            if i == 0:
                first, fingerprints = rows, actual
                assert await counters(engine) == (4, 4, 4, 4)
            else:
                assert actual == fingerprints
                assert await operation_evidence(engine, ds[0]) == first
            if obs is not None:
                rows, drops = obs.channel.drain()
                assert len(rows) == 1 and drops > 0
                item = json.loads(rows[0])
                assert (
                    item["operation"],
                    item["stage"],
                    item["signal"],
                    item["seq"],
                ) == (
                    d.operation.hex,
                    "admission",
                    "started",
                    1,
                )
                assert obs.channel.drain() == ((), 0)
        assert await counters(engine) == (8, 8, 8, 8)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_reused_same_account_mock_task_cannot_be_read_or_replayed(cluster):
    engine, ds = await ranked(cluster, operation_count=2)
    native = []

    @event.listens_for(engine.sync_engine, "handle_error")
    def fixture_exception(context):
        error = context.original_exception.__cause__
        if type(error) is asyncpg.UniqueViolationError:
            native.append((error.sqlstate, error.constraint_name))

    try:
        first_id, second_id = ds
        assert first_id.operation != second_id.operation
        async with engine.begin() as conn:
            trusted_constraint = (
                await conn.execute(
                    text(
                        """
                SELECT c.conname FROM pg_constraint c
                WHERE c.conrelid='modelscope_durable.job'::regclass
                  AND c.contype='u'
                  AND pg_get_constraintdef(c.oid)='UNIQUE (account, task_id)'
            """
                    )
                )
            ).scalar_one()
        assert trusted_constraint == "job_account_task_id_key"

        first_wire, _, first_factory = wire()
        first_result = await generator().generate_ranked_images(
            PROMPT, dispatch=first_id, provider=provider(engine, first_factory)
        )
        first = await operation_evidence(engine, first_id)
        ready_evidence(first_result, first, 0)
        assert first_wire == [("POST", _API), ("GET", _API), ("GET", CDN)] * 4
        assert await counters(engine) == (4, 4, 4, 4) and native == []

        second_wire, models, reused_factory = wire()
        for _ in range(2):
            new_result = await generator().generate_ranked_images(
                PROMPT, dispatch=second_id, provider=provider(engine, reused_factory)
            )
            assert not new_result.ready
            assert new_result.reports[-1].reason.value == "uncertain"
        assert second_wire == [("POST", _API)] and models == [_EXPECTED[0]]
        assert await operation_evidence(engine, second_id) == (
            (0, "dispatching", None, 0, 0, "started", None, None),
        )
        assert await operation_evidence(engine, first_id) == first
        assert await counters(engine) == (5, 5, 5, 4)
        assert native == [("23505", trusted_constraint)]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_default_real_denial_has_no_attempt_or_physical_event(cluster):
    engine, (d,) = await ranked(cluster)
    try:
        calls, _, factory = wire()
        runtime = provider(engine, factory, fixture_ack_contract=False)
        obs = create_observer(d)
        with pytest.raises(RuntimeError, match="generation_not_authorized"):
            await generator().generate_ranked_images(
                PROMPT, dispatch=d, provider=runtime, _obs=obs
            )
        rows, drops = obs.channel.drain()
        assert len(rows) == 1 and not drops
        item = json.loads(rows[0])
        assert (item["signal"], item["mode"], item["method"]) == (
            "denied",
            "pre_wire_denied",
            None,
        )
        assert not calls and await counters(engine) == (0, 0, 0, 0)
    finally:
        await engine.dispose()
