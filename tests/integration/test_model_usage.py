"""These tests require the existing fixture's explicitly isolated PostgreSQL target."""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import text

from app.repositories import model_usage_repo as repo

ROUTE = repo.ModelRoute(
    "text", "or_gemma4_free", "open_router", "google/gemma-4-26b-a4b-it:free"
)


@pytest.mark.asyncio
async def test_attempt_replay_and_snapshot_concurrency(session_maker):
    async def insert(attempt_id, *, observed=False):
        async with session_maker() as db:
            await repo.finish(db, ROUTE, attempt_id, datetime.now(UTC), observed, None)

    duplicate = uuid4()
    await asyncio.gather(
        insert(duplicate, observed=True), insert(duplicate, observed=True)
    )

    async def block():
        async with session_maker() as db:
            await repo.block(db, ROUTE, repo.Blocker.FREE_POLICY)

    await asyncio.gather(block(), *(insert(uuid4()) for _ in range(6)))
    async with session_maker() as db:
        result = await repo.report(db, ROUTE, datetime.now(UTC))
        assert result["day_attempts"] == result["month_attempts"] == 7
        assert result["day_observed"] == result["month_observed"] == 1
        snapshot = result["last_blocker"]
        assert snapshot["day_attempts"] == snapshot["month_attempts"]
        assert 1 <= snapshot["day_attempts"] <= 7
        assert snapshot["reason"] == "free_policy"
        raw = (
            await db.execute(
                text("SELECT count(*) FROM model_call_attempt WHERE attempt_id = :key"),
                {"key": duplicate},
            )
        ).scalar_one()
        assert raw == 1


@pytest.mark.asyncio
async def test_rollover_and_route_scope_in_query(session_maker):
    other = repo.ModelRoute("text", "zveno_gemma4", "zveno", ROUTE.canonical_model)
    async with session_maker() as db:
        await repo.finish(db, ROUTE, uuid4(), datetime.now(UTC), False, None)
        await repo.finish(db, other, uuid4(), datetime.now(UTC), False, None)
        today = await repo.report(db, ROUTE, datetime.now(UTC))
        assert today["day_attempts"] == today["month_attempts"] == 1
        later = await repo.report(db, ROUTE, datetime.now(UTC) + timedelta(days=32))
        assert later["day_attempts"] == later["month_attempts"] == 0
