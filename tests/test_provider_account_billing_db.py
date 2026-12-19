import asyncio
from datetime import UTC, datetime, timedelta

import pytest
import sqlalchemy as sa
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.db.models.provider_account_billing import ProviderAccountBilling
from app.repositories.provider_account_billing_repo import (
    ProviderAccountBillingRepository,
)
from tests.database import alembic_config, upgrade_test_database

HEAD = "620fc1579fbd"
PREVIOUS = "d61121e2c38a"
ACCOUNT = "a" * 32
TABLE = ProviderAccountBilling.__table__


@pytest.mark.asyncio
async def test_migration_upgrade_downgrade_reupgrade_on_disposable_database(
    postgres_database, monkeypatch
):
    from alembic import command

    await asyncio.to_thread(upgrade_test_database, postgres_database, PREVIOUS)
    engine = create_async_engine(postgres_database, poolclass=NullPool)

    async def verify(revision, table_exists):
        async with engine.connect() as connection:
            assert (
                await connection.execute(
                    sa.text("SELECT version_num FROM alembic_version")
                )
            ).scalar_one() == revision
            assert (
                await connection.run_sync(
                    lambda sync: sa.inspect(sync).has_table(TABLE.name)
                )
                is table_exists
            )

    try:
        await verify(PREVIOUS, False)
        await asyncio.to_thread(upgrade_test_database, postgres_database, HEAD)
        await verify(HEAD, True)
        async with engine.begin() as connection:
            assert (
                await connection.execute(sa.select(sa.func.count()).select_from(TABLE))
            ).scalar_one() == 0
            await connection.execute(
                sa.insert(TABLE).values(provider="cloudflare", account_id=ACCOUNT)
            )
        # URL is exactly the fixture-created database already independently
        # validated by upgrade_test_database above. This data is disposable.
        with monkeypatch.context() as context:
            context.setenv("DATABASE_URL", postgres_database)
            await asyncio.to_thread(command.downgrade, alembic_config(), PREVIOUS)
        await verify(PREVIOUS, False)
        await asyncio.to_thread(upgrade_test_database, postgres_database, HEAD)
        await verify(HEAD, True)
        async with engine.begin() as connection:
            assert (
                await connection.execute(sa.select(sa.func.count()).select_from(TABLE))
            ).scalar_one() == 0
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_defaults_binding_constraints_and_observation(db_engine):
    sessions = async_sessionmaker(db_engine)
    async with sessions.begin() as session:
        repo = ProviderAccountBillingRepository(session)
        assert await repo.record_dashboard("cloudflare", ACCOUNT, "free")
        row = await repo.get("cloudflare", ACCOUNT)
        assert row.dashboard_status == "free"
        assert row.dashboard_observed_at is not None
        assert row.machine_status == "unverified"
        assert row.zero_cost_guaranteed is False
        assert await repo.get("cloudflare", "b" * 32) is None

    for provider, account, extras in [
        ("cloudflare", ACCOUNT, {}),
        ("cloudflare", "A" * 32, {}),
        ("unknown", "b" * 32, {}),
        ("cloudflare", "b" * 32, {"zero_cost_guaranteed": True}),
        ("cloudflare", "b" * 32, {"dashboard_status": "free"}),
        (
            "cloudflare",
            "b" * 32,
            {"machine_status": "free", "zero_cost_guaranteed": True},
        ),
        (
            "cloudflare",
            "b" * 32,
            {
                "machine_status": "unknown",
                "machine_source": "official_provider_billing",
                "machine_verified_at": datetime.now(UTC),
                "machine_expires_at": datetime.now(UTC) - timedelta(days=1),
            },
        ),
    ]:
        with pytest.raises(IntegrityError):
            async with sessions.begin() as session:
                await session.execute(
                    sa.insert(TABLE).values(
                        provider=provider, account_id=account, **extras
                    )
                )

    # Simulate a later observation timestamp and ensure the UPSERT's ordering
    # predicate prevents an older statement from changing it. Machine columns
    # never change via the operator path.
    now = datetime.now(UTC)
    async with sessions.begin() as session:
        await session.execute(
            sa.update(TABLE)
            .where(TABLE.c.account_id == ACCOUNT)
            .values(
                dashboard_observed_at=now + timedelta(minutes=10),
                zero_cost_guaranteed=True,
                machine_status="free",
                machine_source="official_provider_billing",
                machine_verified_at=now,
                machine_expires_at=now + timedelta(minutes=10),
            )
        )
    async with sessions.begin() as session:
        repo = ProviderAccountBillingRepository(session)
        assert not await repo.record_dashboard("cloudflare", ACCOUNT, "paid")
        row = await repo.get("cloudflare", ACCOUNT)
        assert row.dashboard_status == "free"
        assert row.zero_cost_guaranteed is True
