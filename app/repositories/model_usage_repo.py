"""PostgreSQL inference ledger. No tenant, content or credential fields."""

from dataclasses import asdict, dataclass
from datetime import datetime
from enum import StrEnum
from uuid import UUID
from zoneinfo import ZoneInfo

from sqlalchemy import text

MOSCOW = ZoneInfo("Europe/Moscow")
IDENTITY = "kind, model_key, provider, canonical_model"
KEY = ":kind, :model_key, :provider, :canonical_model"
SAME = "kind = :kind AND model_key = :model_key AND provider = :provider AND canonical_model = :canonical_model"


@dataclass(frozen=True)
class ModelRoute:
    kind: str
    model_key: str
    provider: str
    canonical_model: str


class Blocker(StrEnum):
    MODEL_DISABLED = "model_disabled"
    AVAILABILITY_UNKNOWN = "availability_unknown"
    PLAN_DAILY_LIMIT = "plan_daily_limit"
    PLAN_DAILY_LIMIT_PAIR = "plan_daily_limit_pair"
    FREE_POLICY = "free_policy"
    PROVIDER_AUTH = "provider_auth"
    PROVIDER_LIMIT = "provider_limit"
    PROVIDER_BILLING = "provider_billing"
    PROVIDER_FAILURE = "provider_failure"
    PROVIDER_RESULT_FAILURE = "provider_result_failure"
    TRANSPORT_UNKNOWN = "transport_unknown"


def period(at: datetime):
    if at.tzinfo is None or at.utcoffset() is None:
        raise ValueError("An aware timestamp is required")
    day = at.astimezone(MOSCOW).date()
    return day, day.replace(day=1)


async def _lock(db, route):
    # The lock covers both attempt inserts and snapshots, not provider I/O.
    # A rare hash collision serializes unrelated routes without conflating data.
    key = "|".join(asdict(route).values())
    await db.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": key}
    )
    return (await db.execute(text("SELECT clock_timestamp()"))).scalar_one()


async def finish(
    db,
    route: ModelRoute,
    attempt_id: UUID,
    attempted_at: datetime,
    response_observed: bool,
    blocker: Blocker | None,
):
    day, _ = period(attempted_at)
    async with db.begin():
        now = await _lock(db, route)
        inserted = await db.execute(
            text(
                f"INSERT INTO model_call_attempt (attempt_id, {IDENTITY}, attempted_at, moscow_day, response_observed) "
                f"VALUES (:attempt_id, {KEY}, :at, :day, :observed) "
                "ON CONFLICT (attempt_id) DO NOTHING RETURNING attempt_id"
            ),
            {
                **asdict(route),
                "attempt_id": attempt_id,
                "at": attempted_at,
                "day": day,
                "observed": response_observed,
            },
        )
        if inserted.scalar_one_or_none() is not None and blocker is not None:
            await _snapshot(db, route, blocker, now)


async def _snapshot(db, route: ModelRoute, reason: Blocker, at: datetime):
    day, month = period(at)
    columns = {**asdict(route), "day": day, "month": month}
    result = await db.execute(
        text(
            "SELECT count(*) FILTER (WHERE moscow_day = :day), count(*) "
            f"FROM model_call_attempt WHERE {SAME} AND moscow_day BETWEEN :month AND :day"
        ),
        columns,
    )
    day_count, month_count = result.one()
    await db.execute(
        text(
            f"INSERT INTO model_call_blocker ({IDENTITY}, blocked_at, blocker, day_attempts, month_attempts) "
            f"VALUES ({KEY}, :at, :reason, :day_count, :month_count) "
            f"ON CONFLICT ({IDENTITY}) DO UPDATE SET blocked_at = excluded.blocked_at, "
            "blocker = excluded.blocker, day_attempts = excluded.day_attempts, month_attempts = excluded.month_attempts"
        ),
        {
            **asdict(route),
            "at": at,
            "reason": reason.value,
            "day_count": day_count,
            "month_count": month_count,
        },
    )


async def block(db, route: ModelRoute, reason: Blocker):
    async with db.begin():
        await _snapshot(db, route, reason, await _lock(db, route))


async def report(db, route: ModelRoute, at: datetime):
    day, month = period(at)
    row = (
        (
            await db.execute(
                text(
                    "SELECT "
                    "count(*) FILTER (WHERE moscow_day = :day) AS day_attempts, "
                    "count(*) AS month_attempts, "
                    "count(*) FILTER (WHERE moscow_day = :day AND response_observed) AS day_observed, "
                    "count(*) FILTER (WHERE response_observed) AS month_observed, "
                    f"(SELECT json_build_object('at', blocked_at, 'reason', blocker, 'day_attempts', day_attempts, 'month_attempts', month_attempts) "
                    f"FROM model_call_blocker WHERE {SAME}) AS last_blocker "
                    f"FROM model_call_attempt WHERE {SAME} AND moscow_day BETWEEN :month AND :day"
                ),
                {**asdict(route), "day": day, "month": month},
            )
        )
        .mappings()
        .one()
    )
    return {**asdict(route), "moscow_day": day, "moscow_month": month, **row}
