from uuid import UUID

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.db.models.catruler_model_priority import CatRulerModelPriority
from app.core.db.models.models import Channel, PlatformEnum


async def get_ranked_rows(db: AsyncSession, channel_id: UUID):
    table = CatRulerModelPriority
    statement = (
        select(table.kind, table.position, table.model_key)
        .where(table.channel_id == channel_id)
        .order_by(table.kind, table.position)
    )
    return (await db.execute(statement)).tuples().all()


async def replace_ranked_rows(
    db: AsyncSession,
    channel_id: UUID,
    owner_id: UUID,
    chains: dict[str, tuple[str, ...]],
) -> bool:
    # Channel row serializes replacement even when the priority table has no rows.
    locked = await db.scalar(
        select(Channel.id)
        .where(
            Channel.id == channel_id,
            Channel.user_id == owner_id,
            Channel.platform == PlatformEnum.vk,
        )
        .with_for_update()
    )
    if locked is None:
        return False
    await db.execute(
        delete(CatRulerModelPriority).where(
            CatRulerModelPriority.channel_id == channel_id
        )
    )
    db.add_all(
        CatRulerModelPriority(
            channel_id=channel_id, kind=kind, position=position, model_key=key
        )
        for kind, keys in chains.items()
        for position, key in enumerate(keys, start=1)
    )
    return True
