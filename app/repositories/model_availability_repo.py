from sqlalchemy import func, or_, select, tuple_
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.db.models.model_availability import ModelAvailability


async def get_overrides(
    db: AsyncSession, selections: dict[str, list[str]]
) -> list[ModelAvailability]:
    pairs = [(kind, key) for kind, keys in selections.items() for key in keys]
    result = await db.execute(
        select(ModelAvailability)
        .where(tuple_(ModelAvailability.kind, ModelAvailability.model_key).in_(pairs))
        .execution_options(populate_existing=True)
    )
    return list(result.scalars().all())


async def set_override(
    db: AsyncSession, *, kind: str, model_key: str, enabled: bool, reason: str | None
) -> None:
    stmt = insert(ModelAvailability).values(
        kind=kind, model_key=model_key, enabled=enabled, reason=reason
    )
    await db.execute(
        stmt.on_conflict_do_update(
            index_elements=[ModelAvailability.kind, ModelAvailability.model_key],
            set_={"enabled": enabled, "reason": reason, "updated_at": func.now()},
            where=or_(
                ModelAvailability.enabled.is_distinct_from(enabled),
                ModelAvailability.reason.is_distinct_from(reason),
            ),
        )
    )
