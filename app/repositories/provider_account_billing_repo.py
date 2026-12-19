from sqlalchemy import func
from sqlalchemy.dialects.postgresql import insert

from app.core.db.models.provider_account_billing import ProviderAccountBilling


class ProviderAccountBillingRepository:
    def __init__(self, session):
        self.session = session

    async def get(self, provider: str, account_id: str):
        return await self.session.get(ProviderAccountBilling, (provider, account_id))

    async def record_dashboard(self, provider: str, account_id: str, status: str):
        table = ProviderAccountBilling.__table__
        # Statement time is fixed before lock wait. An older contender cannot
        # overwrite a newer observation after acquiring its row lock.
        statement = insert(table).values(
            provider=provider,
            account_id=account_id,
            dashboard_status=status,
            dashboard_observed_at=func.statement_timestamp(),
        )
        statement = statement.on_conflict_do_update(
            index_elements=[table.c.provider, table.c.account_id],
            set_={
                "dashboard_status": statement.excluded.dashboard_status,
                "dashboard_observed_at": statement.excluded.dashboard_observed_at,
            },
            where=(
                table.c.dashboard_observed_at.is_(None)
                | (
                    table.c.dashboard_observed_at
                    < statement.excluded.dashboard_observed_at
                )
            ),
        ).returning(table.c.dashboard_status)
        return (await self.session.execute(statement)).scalar_one_or_none() is not None
